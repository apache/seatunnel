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
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.workerloss.CheckpointHoldSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.StateStoreCheckpointIDCounter;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Guards the recovery contract for a periodic checkpoint that is in flight when the worker hosting
 * the job's only task group disappears.
 *
 * <p><b>Contract under test.</b> Zeta reports a checkpoint as completed, and therefore as a restore
 * point, only after every subtask durably handed its state to the checkpoint coordinator. Removing
 * the worker that owns the task group while that state hand-off is still pending must therefore:
 *
 * <ol>
 *   <li>keep the job alive instead of failing it: the master restores the pipeline from the last
 *       completed checkpoint onto the surviving worker, and the job stays {@code RUNNING} (the
 *       client's terminal future must not complete);
 *   <li>never publish the interrupted checkpoint: its id must not appear in the restore-eligible
 *       checkpoint data, so a later restore cannot pick up a checkpoint that lost a subtask's
 *       state;
 *   <li>replay the durable writer state into exactly one replacement writer, i.e. the restore point
 *       is the last completed checkpoint rather than a fresh start and there is no duplicate
 *       deployment;
 *   <li>resume checkpoint scheduling on the restored task group with an id newer than the
 *       interrupted checkpoint; and
 *   <li>leave the job operable: it can still be cancelled to a terminal state, the job master is
 *       released, and the fixed-slot pool of the surviving worker is fully unassigned again.
 * </ol>
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The checkpoint coordinator keeps its
 * pending checkpoint, the per-subtask acknowledgement bookkeeping and its "all tasks ready" gate
 * across a pipeline restore, while the failure path tears the task group down, releases its slots
 * and redeploys the pipeline on a different member. Two independent pieces must agree here: the
 * interrupted checkpoint must be aborted without being stored, and the checkpoint id sequence must
 * continue from it instead of being rewound or reused. A regression in the abort path leaves a
 * checkpoint id permanently in flight, so the restored coordinator either expires that id (burning
 * a {@code job.retry.times} attempt on a healthy task group) or never checkpoints again while the
 * job still reports {@code RUNNING}. A regression that stores a partially acknowledged checkpoint
 * is worse: the job keeps reporting {@code RUNNING} and checkpoints keep "completing", so the
 * damage only surfaces when that checkpoint is restored and a subtask's state is missing.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * SplitClusterFaultToleranceIT#testStreamJobRestoreInWorkerDown} removes a worker while the job is
 * writing, but it does not keep a checkpoint's state hand-off open, so whether a checkpoint was
 * pending is left to timing and the abort/replay interaction is not exercised. {@code
 * CheckpointHistoryWindowIT} holds checkpoints in flight with healthy tasks, {@code
 * CheckpointRestoreWithStopIT} restores a stopped job, and {@code CheckpointCoordinatorFailoverIT}
 * switches the master instead of the task-hosting worker. The savepoint coverage ({@code
 * SavepointClusterRestartRestoreIT}, {@code SavepointBusySourceBarrierIT}) interrupts or restores a
 * savepoint on a live worker. No E2E removes the worker that owns the only task group while that
 * task group's checkpoint state is still pending.
 *
 * <p><b>Fixture.</b> One streaming {@code FakeSource -> CheckpointHoldSink} pipeline with {@code
 * checkpoint.interval = 2 s}; the sink carries its consumed-row counter as checkpoint state and
 * parks one armed snapshot inside {@code snapshotState}, which keeps the checkpoint in flight until
 * the worker is removed. The fixture worker is started alone so the task group is provably placed
 * there; a second worker joins afterwards so the restore has a target, and the job id, checkpoint
 * ids and slot bookkeeping are observed through the real {@link SeaTunnelClient} and the master's
 * server state.
 */
@Slf4j
public class WorkerLossDuringCheckpointIT {

    private static final String CONF_FILE = "worker-loss/stream_fake_to_checkpoint_hold_sink.conf";

    /** The fixture produces exactly one pipeline, so its id is always 1. */
    private static final int PIPELINE_ID = 1;

    /** Fixed-slot pool of each worker. */
    private static final int SLOT_NUM = 4;

    private static final long STATE_TIMEOUT_SECONDS = 180L;

    /** Upper bound for a client control call; it must never delay the test-owned teardown. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    /** Completed checkpoints required before the interrupted one is requested. */
    private static final long REQUIRED_CHECKPOINTS = 2L;

    @Test
    public void testCheckpointInFlightWhenTaskWorkerDies() throws Exception {
        String testClusterName = "WorkerLossDuringCheckpointIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl firstWorker = null;
        HazelcastInstanceImpl survivingWorker = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        CompletableFuture<JobStatus> terminal = null;

        try {
            CheckpointHoldSinkWriter.reset();

            // Only one worker exists at submission time, so the single task group of the fixture
            // is provably placed there and removing it is a real task-group loss.
            masterNode =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            firstWorker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 2);
            awaitWorkersRegistered(masterNode, 1);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("worker-loss-during-checkpoint");
            job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE),
                                    jobConfig,
                                    getSeaTunnelConfig(testClusterName))
                            .execute();
            long jobId = job.getJobId();
            terminal = CompletableFuture.supplyAsync(job::waitForJobComplete);

            awaitJobStatus(job, JobStatus.RUNNING);
            awaitCheckpoint(
                    jobClient,
                    jobId,
                    REQUIRED_CHECKPOINTS,
                    "periodic checkpoints before the worker loss");
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(50L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            CheckpointHoldSinkWriter.rowsWritten() > 0,
                                            "the sink has not received any row yet"));

            // The restore needs a target: a second worker with its own fixed slots joins now, so
            // the interrupted task group can only be restored by moving it to this member.
            survivingWorker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 3);
            awaitWorkersRegistered(masterNode, 2);
            // Park the next snapshot. The latch only opens once the worker is gone, so the
            // checkpoint cannot complete between the observation below and the member removal.
            CheckpointHoldSinkWriter.armSnapshotHold();
            Assertions.assertTrue(
                    CheckpointHoldSinkWriter.awaitSnapshotHoldEntered(90L, TimeUnit.SECONDS),
                    "no checkpoint reached the sink's snapshotState, so there was no in-flight"
                            + " checkpoint to interrupt");
            long lastCompletedCheckpointId = newestCheckpoint(jobClient, jobId).getCheckpointId();
            long interruptedCheckpointId = checkpointCounter(masterNode, jobId);
            Assertions.assertTrue(
                    interruptedCheckpointId > lastCompletedCheckpointId,
                    "the in-flight checkpoint must allocate an id newer than the last completed"
                            + " checkpoint, last completed="
                            + lastCompletedCheckpointId
                            + ", counter="
                            + interruptedCheckpointId);
            Assertions.assertEquals(
                    lastCompletedCheckpointId,
                    newestCheckpoint(jobClient, jobId).getCheckpointId(),
                    "the in-flight checkpoint must not be stored as completed yet");
            Assertions.assertFalse(
                    terminal.isDone(),
                    "the job must still be running while the checkpoint is in flight");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "the job must be RUNNING before the worker is removed");

            log.info(
                    "Removing the worker that hosts the task group while checkpoint {} is in"
                            + " flight: jobId={}, lastCompletedCheckpointId={}",
                    interruptedCheckpointId,
                    jobId,
                    lastCompletedCheckpointId);
            CheckpointHoldSinkWriter.disarmSnapshotHold();
            firstWorker.shutdown();
            firstWorker = null;
            // The node is closed now; unblock the parked thread from the dead task group so the
            // test JVM does not keep it around.
            CheckpointHoldSinkWriter.releaseSnapshotHold();

            // (1) The job survives the worker loss and the task group is restored on the surviving
            // worker, not merely reported RUNNING.
            awaitTaskGroupRestoredOn(survivingWorker, masterNode, jobId);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "a worker loss during a checkpoint must not fail or stop the job");
            Assertions.assertFalse(
                    terminal.isDone(),
                    "the client terminal future must not complete for a recovered job");

            // (2) The sink writer is replayed from durable state: one replacement writer, one
            // restore call, real state. A fresh writer or a second deployment fails this.
            Awaitility.await()
                    .atMost(60L, TimeUnit.SECONDS)
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        1,
                                        CheckpointHoldSinkWriter.restoreCalls(),
                                        "the restored writer must be replayed from the durable"
                                                + " checkpoint state exactly once");
                                Assertions.assertEquals(
                                        2,
                                        CheckpointHoldSinkWriter.writerCreations(),
                                        "the pipeline must be deployed exactly once after the"
                                                + " worker loss");
                                Assertions.assertTrue(
                                        CheckpointHoldSinkWriter.restoredRows() > 0,
                                        "the restored writer must start from the checkpoint's row"
                                                + " counter instead of 0");
                            });

            // (3) The interrupted checkpoint is not a restore point.
            List<JobPipelineCheckpointData> checkpoints =
                    checkpoints(jobClient, jobId, RestoreMode.CHECKPOINT);
            Assertions.assertNotNull(checkpoints, "checkpoint data must remain readable");
            Assertions.assertTrue(
                    checkpoints.stream()
                            .noneMatch(data -> data.getCheckpointId() == interruptedCheckpointId),
                    "the interrupted checkpoint "
                            + interruptedCheckpointId
                            + " must never be published as a restore point, but it is in "
                            + checkpoints.stream()
                                    .map(JobPipelineCheckpointData::getCheckpointId)
                                    .collect(Collectors.toList()));

            // (4) Checkpoint scheduling resumes on the restored task group with a newer id.
            awaitCheckpointAfter(jobClient, jobId, interruptedCheckpointId);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "the job must stay RUNNING after checkpoints resume");
            Assertions.assertFalse(terminal.isDone(), "the recovered job must not terminate");

            // (5) The job is still operable and gives everything back.
            runBounded("cancel recovered job", () -> jobClient.cancelJob(jobId));
            awaitJobStatus(job, JobStatus.CANCELED);
            JobResult result = job.waitForJobCompleteV2();
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    result.getStatus(),
                    "the recovered job must cancel to CANCELED, but the client got "
                            + result.getStatus());
            Assertions.assertNull(result.getError(), "a cancelled job must not carry a failure");
            awaitJobMasterReleased(masterNode, jobId);
            awaitEmptyPool(survivingWorker);
            Assertions.assertEquals(
                    "CANCELED",
                    jobClient.getJobStatus(jobId),
                    "the finished-job status must remain CANCELED");
        } finally {
            // The snapshot gate is released first so a parked writer cannot keep the cancel below
            // from completing.
            CheckpointHoldSinkWriter.disarmSnapshotHold();
            CheckpointHoldSinkWriter.releaseSnapshotHold();
            final ClientJobProxy jobToCancel = job;
            if (jobToCancel != null) {
                runBoundedQuietly("cancel job", jobToCancel::cancelJob);
            }
            // The client and every owned member are torn down independently: one failing close
            // must never skip the remaining shutdowns.
            final SeaTunnelClient clientToClose = engineClient;
            if (clientToClose != null) {
                runBoundedQuietly("close engine client", clientToClose::close);
            }
            final HazelcastInstanceImpl survivingWorkerToStop = survivingWorker;
            if (survivingWorkerToStop != null) {
                runBoundedQuietly("shut down surviving worker", survivingWorkerToStop::shutdown);
            }
            final HazelcastInstanceImpl firstWorkerToStop = firstWorker;
            if (firstWorkerToStop != null) {
                runBoundedQuietly("shut down first worker", firstWorkerToStop::shutdown);
            }
            final HazelcastInstanceImpl masterToStop = masterNode;
            if (masterToStop != null) {
                runBoundedQuietly("shut down master", masterToStop::shutdown);
            }
        }
    }

    /**
     * Runs a client control call on a test-owned daemon executor and waits at most {@link
     * #CANCEL_TIMEOUT_SECONDS}.
     *
     * <p>{@link ClientJobProxy#cancelJob()} and the client close join a remote operation without
     * any test-controlled timeout. Running them here keeps the test in control when the master does
     * not answer; the daemon thread is abandoned after the bounded wait.
     */
    private static void runBounded(String action, ThrowingRunnable call) throws Exception {
        ExecutorService executor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "worker-loss-checkpoint-" + action);
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            executor.submit(
                            () -> {
                                call.run();
                                return null;
                            })
                    .get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    /** Best-effort bounded control call used on teardown; it never replaces the actual failure. */
    private static void runBoundedQuietly(String action, ThrowingRunnable call) {
        try {
            runBounded(action, call);
        } catch (Throwable controlFailure) {
            log.warn("Could not {} during teardown", action, controlFailure);
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots make "the restored task group owns slots on the surviving worker and gives
        // them back" observable.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        // WAIT keeps the restored pipeline admitted instead of failing it when the replacement
        // slot is momentarily unavailable.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        return seaTunnelConfig;
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected job status for job " + job.getJobId()));
    }

    private static void awaitCheckpoint(
            JobClient jobClient, long jobId, long requiredId, String description) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData newest = newestCheckpoint(jobClient, jobId);
                            Assertions.assertNotNull(
                                    newest,
                                    "No checkpoint for " + description + " of job " + jobId);
                            Assertions.assertTrue(
                                    newest.getCheckpointId() >= requiredId,
                                    "Waiting for checkpoint id >= "
                                            + requiredId
                                            + " for "
                                            + description
                                            + ", but the latest is "
                                            + newest.getCheckpointId());
                        });
    }

    private static void awaitCheckpointAfter(
            JobClient jobClient, long jobId, long interruptedCheckpointId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData newest = newestCheckpoint(jobClient, jobId);
                            Assertions.assertNotNull(
                                    newest, "the restored pipeline completed no checkpoint");
                            Assertions.assertTrue(
                                    newest.getCheckpointId() > interruptedCheckpointId,
                                    "checkpoint ids must continue past the interrupted checkpoint "
                                            + interruptedCheckpointId
                                            + ", but the newest is "
                                            + newest.getCheckpointId());
                        });
    }

    /**
     * Waits until every physical vertex of the job runs on the surviving worker. Reading the
     * address from the master's physical plan proves the engine really moved the task group to the
     * replacement member instead of just reporting the job as RUNNING.
     */
    private static void awaitTaskGroupRestoredOn(
            HazelcastInstanceImpl worker, HazelcastInstanceImpl masterNode, long jobId) {
        Address expectedAddress = worker.getCluster().getLocalMember().getAddress();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobMaster jobMaster = jobMaster(masterNode, jobId);
                            Assertions.assertNotNull(
                                    jobMaster, "the recovered job must keep its job master");
                            List<TaskGroupVertex> vertices =
                                    jobMaster.getPhysicalPlan().getPipelineList().stream()
                                            .flatMap(
                                                    pipeline ->
                                                            pipeline.getPhysicalVertexList()
                                                                    .stream())
                                            .collect(Collectors.toList());
                            Assertions.assertFalse(
                                    vertices.isEmpty(),
                                    "the recovered job must still have physical vertices");
                            for (TaskGroupVertex vertex : vertices) {
                                Assertions.assertEquals(
                                        ExecutionState.RUNNING,
                                        vertex.getExecutionState(),
                                        "every vertex of the recovered job must be RUNNING, but "
                                                + vertex.getTaskFullName()
                                                + " is "
                                                + vertex.getExecutionState());
                                Assertions.assertEquals(
                                        expectedAddress,
                                        HazelcastMemberEndpoints.toAddress(
                                                vertex.executionEndpoint()),
                                        "the restored task group must run on the surviving worker");
                            }
                        });
    }

    private static void awaitJobMasterReleased(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        jobMaster(node, jobId),
                                        "a cancelled job must release its job master"));
    }

    /** Waits until the fixed-slot pool of the surviving worker is fully unassigned again. */
    private static void awaitEmptyPool(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(node);
                            Assertions.assertEquals(
                                    0,
                                    profile.getAssignedSlots().length,
                                    "a cancelled job must release every fixed slot: "
                                            + profile.getAssignedSlots().length
                                            + " still assigned");
                            Assertions.assertEquals(
                                    SLOT_NUM,
                                    profile.getUnassignedSlots().length,
                                    "every fixed slot must be back in the pool");
                            Assertions.assertEquals(
                                    profile.getProfile().getHeapMemory().getBytes(),
                                    profile.getUnassignedResource().getHeapMemory().getBytes(),
                                    "the pool must report its whole heap as unassigned again");
                        });
    }

    private static void awaitWorkersRegistered(HazelcastInstanceImpl node, int expectedWorkers) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer server = seaTunnelServer(node);
                            Assertions.assertNotNull(
                                    server.getCoordinatorService(),
                                    "the coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    server.getCoordinatorService()
                                            .getResourceManager()
                                            .workerCount(Collections.emptyMap()),
                                    "Waiting for the expected workers to register their slots");
                        });
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(30L, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize,
                                        node.getCluster().getMembers().size(),
                                        "Waiting for the cluster to reach the expected size"));
    }

    /** Returns the newest completed checkpoint of the fixture pipeline, or {@code null}. */
    private static JobPipelineCheckpointData newestCheckpoint(JobClient jobClient, long jobId) {
        List<JobPipelineCheckpointData> checkpoints =
                checkpoints(jobClient, jobId, RestoreMode.CHECKPOINT);
        if (checkpoints == null) {
            return null;
        }
        return checkpoints.stream()
                .filter(data -> data.getPipelineId() == PIPELINE_ID)
                .max(Comparator.comparingLong(JobPipelineCheckpointData::getCheckpointId))
                .orElse(null);
    }

    /**
     * Reads checkpoint data defensively: while the engine is replacing the job master the client
     * call can fail, and returning {@code null} keeps the helper usable inside Awaitility, which
     * only retries assertion failures.
     */
    private static List<JobPipelineCheckpointData> checkpoints(
            JobClient jobClient, long jobId, RestoreMode restoreMode) {
        try {
            return jobClient.getCheckpointData(jobId, restoreMode);
        } catch (Exception e) {
            log.debug("Checkpoint data is not available yet: {}", e.getMessage());
            return null;
        }
    }

    /**
     * Reads the per-pipeline checkpoint id counter. The in-flight checkpoint allocated its id from
     * this counter, so a value newer than the last completed checkpoint proves the parked snapshot
     * belongs to a checkpoint that was actually requested instead of merely a running task.
     */
    private static long checkpointCounter(HazelcastInstanceImpl node, long jobId) {
        CounterStateStore<String> checkpointCounterStore =
                seaTunnelServer(node).getEngineContext().getStateStores().checkpointCounterStore();
        Long counter =
                checkpointCounterStore.get(
                        StateStoreCheckpointIDCounter.convertLongIntToBase64(jobId, PIPELINE_ID));
        return counter == null ? 0L : counter;
    }

    private static JobMaster jobMaster(HazelcastInstanceImpl node, long jobId) {
        return seaTunnelServer(node).getCoordinatorService().getJobMaster(jobId);
    }

    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl node) {
        SeaTunnelServer server = seaTunnelServer(node);
        Assertions.assertTrue(
                server.getSlotService() instanceof DefaultSlotService,
                "This test needs the default fixed-slot service, but got "
                        + server.getSlotService());
        return ((DefaultSlotService) server.getSlotService()).getWorkerProfile();
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }
}
