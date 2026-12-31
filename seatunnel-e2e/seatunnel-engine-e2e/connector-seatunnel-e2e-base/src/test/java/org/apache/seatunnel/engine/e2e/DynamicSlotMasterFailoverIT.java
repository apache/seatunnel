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
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.e2e.jobisolation.CheckpointIsolationProbeLog;
import org.apache.seatunnel.engine.e2e.jobisolation.CheckpointIsolationProbeLog.Event;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.checkpoint.handover.FinalCheckpointStatus;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.FinalCheckpointStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.StandaloneResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;
import org.apache.seatunnel.resource.process.SeaTunnelProcessWorker;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * End-to-end guard for the lifecycle of dynamically created slots across a master failover.
 *
 * <p><b>The contract.</b> With {@code dynamic-slot: true} (the engine default), a worker creates a
 * fresh slot for every task group a job asks for and records the job as the slot owner. While a job
 * runs, its slots are persisted in {@code engine_ownedSlotProfilesIMap} together with the task
 * group they serve. When the active master dies, the promoted master must <em>adopt</em> exactly
 * those still-active slots for the restored job instead of asking the worker for new ones: the
 * worker keeps running the pre-failover task groups, so a fresh allocation would leave the old
 * slots assigned to nobody while the job's new ownership record points at different slots. This
 * test pins the whole path: two master nodes and one worker start a streaming job with two task
 * groups on a worker whose fixed slot count is one; after a periodic checkpoint the active master
 * is killed; the promoted master must restore the job to RUNNING and keep checkpointing using the
 * same two dynamic slot ids, with exactly one ownership record per task group. Cancelling the
 * restored job must then return every dynamic slot (the worker's assigned set becomes empty,
 * released dynamic slots do not become fixed slots, no ownership record remains, and the job master
 * is released).
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Dynamic slots are discarded rather
 * than returned to a fixed pool, so {@code assignedSlots} on the worker is the only record of which
 * slots are still in use. The failover restore path has two competing ways to obtain a slot: reuse
 * the persisted, still-active slot ({@code JobMaster#getReusableSlot}) or request a new one from
 * the resource manager. If reuse stops working for dynamic slots, the job keeps running on its
 * adopted tasks and every contract at the job level still passes - RUNNING status, checkpoints,
 * data - but the worker accumulates assigned slots that the new master no longer references. On a
 * long-lived cluster that drift grows with every master switch, corrupts the advertised resource
 * view and eventually makes capacity-based scheduling wrong. The fixed-slot reuse test (#11458)
 * asserts only that the restored job owns the same <em>number</em> of fixed slots; the existing
 * split-cluster failover tests run with dynamic slots but never inspect which slots the restored
 * job actually owns. No existing test compares the dynamic slot identity across a master failover.
 *
 * <p><b>Determinism.</b> The cluster runs inside the test JVM, so the test reads the worker's slot
 * service directly. The streaming fixture reads one bounded split and then stays idle, which keeps
 * the job RUNNING with both task groups (and therefore both slots) deployed until the test cancels
 * it. Slot observations are waits on the worker profile, and the post-failover assertion runs only
 * after a checkpoint completed on the new master, so it cannot race the restore: a new checkpoint
 * means the restored tasks acknowledged a barrier through the slots under test.
 */
@Slf4j
public class DynamicSlotMasterFailoverIT {

    private static final String CONF_FILE =
            "dynamic-slot-failover/stream_fake_to_console_dynamic_slot.conf";

    private static final String JOB_NAME = "DynamicSlotMasterFailoverIT";

    /** Deliberately one, so the two task groups cannot be served by a fixed pool. */
    private static final int SLOT_NUM = 1;

    /** One split enumerator plus one chained reader/writer task group. */
    private static final int EXPECTED_TASK_GROUP_SLOTS = 2;

    /** Enumerator, reader and writer each report status, even when they share a slot. */
    private static final int EXPECTED_TASKS = 3;

    private static final long STATE_TIMEOUT_SECONDS = 120L;

    private static final long SLOT_TIMEOUT_SECONDS = 60L;

    @Test
    public void testDynamicSlotsAreReusedAcrossMasterFailover() throws Exception {
        verifyFailover(false, FailoverPoint.RUNNING, null);
    }

    @Test
    void threadTasksReportReadyWhileTheNewMasterAdoptsTheirSlots() throws Exception {
        verifyFailover(false, FailoverPoint.STARTING_THREAD, null);
    }

    @Test
    void threadTasksStartAfterAnOwnershipReadFailureDuringFailover() throws Exception {
        verifyFailover(false, FailoverPoint.STARTING_THREAD_READ_FAILURE, null);
    }

    @Test
    public void jobProcessReusesDynamicSlotsAcrossMasterFailover() throws Exception {
        verifyFailover(true, FailoverPoint.RUNNING, null);
    }

    @Test
    void processJobSurvivesSlotReleaseTimeoutDuringTakeover() throws Exception {
        verifyFailover(true, FailoverPoint.SLOT_RELEASE_TIMEOUT, null);
    }

    @Test
    public void finalCheckpointSurvivesDelayedProcessReports(@TempDir Path dir) throws Exception {
        verifyFinalCheckpoint(dir, FailoverPoint.FINAL_REPORTS);
    }

    @Test
    void confirmedCheckpointDoesNotReplayAfterWorkerLoss(@TempDir Path dir) throws Exception {
        verifyFinalCheckpoint(dir, FailoverPoint.FINAL_WORKER_LOSS);
    }

    @Test
    void confirmedCheckpointSurvivesChildLossBeforeTerminalReports(@TempDir Path dir)
            throws Exception {
        verifyFinalCheckpoint(dir, FailoverPoint.FINAL_CHILD_LOSS);
    }

    private void verifyFinalCheckpoint(Path dir, FailoverPoint point) throws Exception {
        Path batch = dir.resolve("batch.conf");
        Path probe = dir.resolve("transactions.log");
        List<Integer> ids = IntStream.range(0, 30).boxed().collect(Collectors.toList());
        String rows =
                ids.stream()
                        .map(id -> "{kind = \"INSERT\", fields = [" + id + "]}")
                        .collect(Collectors.joining(", ", "rows = [", "]"));
        Files.writeString(
                batch,
                Files.readString(Path.of(TestUtils.getResource(CONF_FILE)))
                        .replace("STREAMING", "BATCH")
                        .replace("row.num = 1000", rows)
                        .replace("Console {", "CheckpointIsolationProbe {")
                        .replace(
                                "log.print.data = false",
                                "probe_file = \"" + probe.toUri().getPath() + "\""));
        verifyFailover(true, point, batch);
        List<Event> events = CheckpointIsolationProbeLog.read(probe);
        Assertions.assertEquals(
                1, events.stream().filter(e -> e.is(CheckpointIsolationProbeLog.WRITER)).count());
        Assertions.assertEquals(
                1,
                events.stream()
                        .filter(
                                e ->
                                        e.is(CheckpointIsolationProbeLog.SNAPSHOT)
                                                && e.getCheckpointId()
                                                        == Barrier.PREPARE_CLOSE_BARRIER_ID)
                        .count());
        Assertions.assertEquals(
                List.of("writer=1 rows=30 ids=" + ids),
                events.stream()
                        .filter(e -> e.is(CheckpointIsolationProbeLog.COMMIT))
                        .map(Event::getDetail)
                        .collect(Collectors.toList()),
                events::toString);
    }

    private enum FailoverPoint {
        RUNNING,
        STARTING_THREAD,
        STARTING_THREAD_READ_FAILURE,
        SAVEPOINT_ISSUED,
        SAVEPOINT_CONFIRMED,
        SLOT_RELEASE_TIMEOUT,
        CANCELING,
        FINAL_REPORTS,
        FINAL_WORKER_LOSS,
        FINAL_CHILD_LOSS
    }

    @Test
    void resumedCancellationReleasesThreadSlots() throws Exception {
        verifyFailover(false, FailoverPoint.CANCELING, null);
    }

    @Test
    void resumedCancellationReleasesProcessSlots() throws Exception {
        verifyFailover(true, FailoverPoint.CANCELING, null);
    }

    @Test
    void confirmedProcessSavepointSurvivesMasterFailover() throws Exception {
        verifyFailover(true, FailoverPoint.SAVEPOINT_CONFIRMED, null);
    }

    @Test
    void unconfirmedProcessSavepointDoesNotResume() throws Exception {
        verifyFailover(true, FailoverPoint.SAVEPOINT_ISSUED, null);
    }

    private void verifyFailover(boolean process, FailoverPoint point, Path batch) throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        TakeoverGate fault = new TakeoverGate();
        boolean failOwnershipRead = point == FailoverPoint.STARTING_THREAD_READ_FAILURE;
        boolean startingThread = point == FailoverPoint.STARTING_THREAD || failOwnershipRead;
        Queue<Runnable> restores = new ConcurrentLinkedQueue<>();
        Queue<TaskExecutionState> held = new ConcurrentLinkedQueue<>();
        String testClusterName = "DynamicSlotMasterFailoverIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        try {
            masterNode1 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            newSeaTunnelConfig(testClusterName), fault);
            masterNode2 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            newSeaTunnelConfig(testClusterName), fault);
            SeaTunnelConfig workerConfig = newSeaTunnelConfig(testClusterName);
            if (process) {
                workerConfig
                        .getEngineConfig()
                        .setWorkerResourceManager(WorkerExecutionMode.PROCESS);
            }
            if (process
                    && (point == FailoverPoint.RUNNING
                            || point == FailoverPoint.SLOT_RELEASE_TIMEOUT)) {
                workerConfig.getEngineConfig().setJobProcessLimit(2);
            }
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);

            awaitClusterSize(masterNode1, 3);
            HazelcastInstanceImpl activeMaster = awaitActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl standbyMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;
            SeaTunnelServer workerServer = getServer(workerNode);
            awaitWorkerRegistered(activeMaster);
            TaskExecutionService tasks = workerServer.getTaskExecutionService();
            Assertions.assertEquals(process, workerServer instanceof SeaTunnelProcessWorker);
            if (batch != null
                    || point == FailoverPoint.SAVEPOINT_CONFIRMED
                    || point == FailoverPoint.SAVEPOINT_ISSUED) {
                holdTerminalReports(workerServer, held, release);
            } else if (startingThread) {
                holdInitialRestores(workerServer, restores, release);
            }

            Common.setDeployMode(DeployMode.CLIENT);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            String jobFile = batch == null ? TestUtils.getResource(CONF_FILE) : batch.toString();
            ClientJobProxy jobProxy =
                    engineClient
                            .createExecutionContext(
                                    jobFile, jobConfig, newSeaTunnelConfig(testClusterName))
                            .execute();
            long jobId = jobProxy.getJobId();
            if (batch != null) {
                awaitFinalHandover(
                        activeMaster,
                        standbyMaster,
                        jobProxy,
                        tasks,
                        held,
                        point == FailoverPoint.FINAL_CHILD_LOSS
                                ? batch.resolveSibling("transactions.log")
                                : null);
                if (point == FailoverPoint.FINAL_WORKER_LOSS) {
                    // The promoted master has confirmed the commit, but the receipts only exist on
                    // the worker.
                    JobMaster promoted =
                            getServer(standbyMaster).getCoordinatorService().getJobMaster(jobId);
                    workerNode.shutdown();
                    awaitJobStatus(jobProxy, JobStatus.FAILED);
                    Assertions.assertEquals(
                            0,
                            promoted.getPhysicalPlan()
                                    .getPipelineList()
                                    .get(0)
                                    .getPipelineRestoreNum());
                    awaitNoOwnershipRecord(standbyMaster, jobId);
                    awaitJobMasterReleased(standbyMaster, jobId);
                    return;
                }
                release.countDown();
                awaitJobStatus(jobProxy, JobStatus.FINISHED);
                Assertions.assertEquals(EXPECTED_TASK_GROUP_SLOTS, held.size(), held::toString);
                awaitNoAssignedSlots(workerServer);
                awaitNoOwnershipRecord(workerNode, jobId);
                awaitJobMasterReleased(standbyMaster, jobId);
                Awaitility.await()
                        .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                "0",
                                                workerServer
                                                        .getSlotService()
                                                        .getWorkerProfile()
                                                        .processSummary()
                                                        .get("reserved")));
                JobMetrics metrics =
                        getServer(standbyMaster)
                                .getCoordinatorService()
                                .getJobHistoryService()
                                .getJobMetrics(jobId);
                Assertions.assertEquals(
                        30L,
                        metrics.get(MetricNames.SINK_WRITE_COUNT).stream()
                                .mapToLong(metric -> ((Number) metric.value()).longValue())
                                .sum());
                return;
            }
            log.warn("Submitted job {} for dynamic-slot master-failover guard", jobId);

            awaitJobStatus(jobProxy, JobStatus.RUNNING);
            PipelineLocation pipeline = new PipelineLocation(jobId, 1);
            long checkpointBeforeFailover;
            if (startingThread) {
                // All tasks have reported WAITING_RESTORE. None has sent READY_START yet.
                IMap<Object, Object> states = activeMaster.getMap(Constant.IMAP_RUNNING_JOB_STATE);
                Awaitility.await()
                        .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        restores.size() == EXPECTED_TASKS
                                                && states.get(pipeline) == PipelineStatus.RUNNING);
                fault.startingJobId = jobId;
                checkpointBeforeFailover = 0;
            } else {
                checkpointBeforeFailover = awaitCheckpointAtLeast(activeMaster, jobId, 2L);
            }
            Assertions.assertEquals(
                    process,
                    workerServer
                                    .getEngineContext()
                                    .getStateStores()
                                    .finalCheckpointStore()
                                    .get(pipeline)
                            != null,
                    "Only a process allocation should publish final checkpoint ownership");

            Set<Integer> slotsBeforeFailover =
                    awaitAssignedDynamicSlots(workerServer, jobId, EXPECTED_TASK_GROUP_SLOTS);
            assertNoFixedSlots(workerServer);
            Map<TaskGroupLocation, SlotProfile> published =
                    assertOwnedSlots(workerNode, workerServer, jobId, slotsBeforeFailover);
            log.warn("Job {} owns dynamic slots {} before failover", jobId, slotsBeforeFailover);

            if (point == FailoverPoint.SAVEPOINT_CONFIRMED
                    || point == FailoverPoint.SAVEPOINT_ISSUED) {
                awaitSavepointHandover(
                        activeMaster,
                        standbyMaster,
                        jobProxy,
                        held,
                        release,
                        point == FailoverPoint.SAVEPOINT_CONFIRMED);
                awaitNoAssignedSlots(workerServer);
                awaitNoOwnershipRecord(workerNode, jobId);
                awaitJobMasterReleased(standbyMaster, jobId);
                return;
            }

            if (point == FailoverPoint.CANCELING) {
                // Freeze the exact crash boundary after persisting user intent and before the
                // first cancel RPC. The promoted master must not require another slot grant.
                IMap<Object, Object> states = activeMaster.getMap(Constant.IMAP_RUNNING_JOB_STATE);
                Assertions.assertTrue(
                        states.replace(jobId, JobStatus.RUNNING, JobStatus.CANCELING));
                activeMaster.shutdown();
                awaitCoordinatorActive(standbyMaster, 60);
                awaitJobStatus(jobProxy, JobStatus.CANCELED);
                awaitNoAssignedSlots(workerServer);
                awaitNoOwnershipRecord(workerNode, jobId);
                awaitJobMasterReleased(standbyMaster, jobId);
                return;
            }

            if (process) {
                // Stop between a real grant and publication. Include an extra grant for the
                // running job as well as the first grant for a job with no child to renew it.
                reserveWithoutDeployment(activeMaster, jobId);
                reserveWithoutDeployment(activeMaster, jobId + 1);
                Assertions.assertEquals(
                        EXPECTED_TASK_GROUP_SLOTS + 2, assignedDynamicSlots(workerServer).size());
                Assertions.assertFalse(
                        workerServer.getSlotService().getWorkerProfile().accepts(jobId + 2));
            }

            if (point == FailoverPoint.SLOT_RELEASE_TIMEOUT) {
                fault.orphanJobId = jobId + 1;
            }

            if (failOwnershipRead) {
                failFirstOwnershipRead(getServer(standbyMaster), pipeline);
            }

            // Kill the active master while the worker keeps the job's tasks and slots running.
            activeMaster.shutdown();
            awaitCoordinatorActive(standbyMaster, 60);

            if (startingThread) {
                // The replacement JobMaster is visible to RPCs, but restorePipelineState has
                // not run. Let the worker send its one-shot READY_START reports in this window.
                Assertions.assertTrue(fault.entered.await(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                release.countDown();
                JobMaster promoted =
                        getServer(standbyMaster).getCoordinatorService().getJobMaster(jobId);
                CheckpointManager manager = promoted.getCheckpointManager();
                Map<Long, SeaTunnelTaskState> reports =
                        manager.getCheckpointCoordinator(1).getPipelineTaskStatus();
                CountDownLatch received = new CountDownLatch(1);
                if (failOwnershipRead) {
                    Assertions.assertTrue(
                            manager.getCheckpointCoordinator(1)
                                    .getFinalCheckpoint()
                                    .isRecovering());
                    observeReadyReport(promoted, manager, received);
                }
                // Keep one restore pending across restorePipelineState. A RUNNING vertex does not
                // mean all its tasks have received the start notification.
                while (restores.size() > 1) {
                    restores.remove().run();
                }
                if (failOwnershipRead) {
                    Assertions.assertTrue(received.await(20, TimeUnit.SECONDS));
                    ReflectionUtils.setField(promoted, "checkpointManager", manager);
                    Assertions.assertTrue(
                            reports.isEmpty(), "Startup must wait for ownership resolution");
                } else {
                    Awaitility.await()
                            .atMost(20, TimeUnit.SECONDS)
                            .until(() -> reports.containsValue(SeaTunnelTaskState.READY_START));
                }
                fault.acknowledge.complete(null);
                Awaitility.await()
                        .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .until(() -> promoted.getPhysicalPlan().getPipelineList().get(0).isRunning);
                Assertions.assertTrue(
                        reports.containsValue(SeaTunnelTaskState.READY_START),
                        "Restoring the coordinator discarded an earlier task report");
                restores.remove().run();
            } else if (point == FailoverPoint.SLOT_RELEASE_TIMEOUT) {
                Assertions.assertTrue(fault.entered.await(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                Map.Entry<TaskGroupLocation, SlotProfile> live =
                        published.entrySet().iterator().next();
                OwnershipClaim claim =
                        new OwnershipClaim(
                                live.getKey(),
                                live.getValue().getSequence(),
                                (Long)
                                        workerNode
                                                .getMap(Constant.IMAP_RUNNING_JOB_STATE)
                                                .get(PhysicalVertex.executionIdKey(live.getKey())),
                                false);
                Assertions.assertEquals(
                        OwnershipStatus.RETRYABLE,
                        getServer(standbyMaster)
                                .getCoordinatorService()
                                .checkTaskGroupOwnership(
                                        live.getValue().getWorker(),
                                        workerNode.getCluster().getLocalMember().getUuid(),
                                        List.of(claim))[0],
                        "A release timeout must not revoke a running task's lease");
                fault.acknowledge.complete(null);
            }
            awaitJobStatus(jobProxy, JobStatus.RUNNING);
            long checkpointAfterFailover =
                    awaitCheckpointAbove(standbyMaster, jobId, checkpointBeforeFailover);
            log.warn(
                    "Job {} completed checkpoint {} after failover",
                    jobId,
                    checkpointAfterFailover);

            // The contract under test: adoption, not re-allocation. A fresh dynamic slot has a new
            // id, so comparing the exact id set catches both a duplicate assignment and a silent
            // re-allocation that happens to keep the count at two.
            Set<Integer> slotsAfterFailover = assignedDynamicSlots(workerServer);
            Assertions.assertEquals(
                    slotsBeforeFailover,
                    slotsAfterFailover,
                    "the promoted master must reuse the still-active dynamic slots instead of"
                            + " requesting new ones; before: "
                            + slotsBeforeFailover
                            + ", after: "
                            + slotsAfterFailover);
            assertNoFixedSlots(workerServer);
            assertOwnedSlots(workerNode, workerServer, jobId, slotsBeforeFailover);
            if (process) {
                Assertions.assertTrue(
                        workerServer.getSlotService().getWorkerProfile().accepts(jobId + 2),
                        "Takeover must return the unpublished job's process capacity");
            }

            // A second checkpoint after the observation makes sure the adopted tasks keep running
            // through the slots, rather than the identity matching only in the restore window.
            Assertions.assertEquals(
                    process,
                    getServer(standbyMaster)
                                    .getEngineContext()
                                    .getStateStores()
                                    .finalCheckpointStore()
                                    .get(pipeline)
                            != null,
                    "Master failover must preserve the original worker execution policy");
            awaitCheckpointAbove(standbyMaster, jobId, checkpointAfterFailover);

            jobProxy.cancelJob();
            awaitJobStatus(jobProxy, JobStatus.CANCELED);
            awaitNoAssignedSlots(workerServer);
            awaitNoOwnershipRecord(workerNode, jobId);
            awaitJobMasterReleased(standbyMaster, jobId);
            assertNoFixedSlots(workerServer);
        } finally {
            fault.acknowledge.complete(null);
            release.countDown();
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                if (workerNode != null) {
                    workerNode.shutdown();
                }
                if (masterNode2 != null) {
                    masterNode2.shutdown();
                }
                if (masterNode1 != null) {
                    masterNode1.shutdown();
                }
            }
        }
    }

    private static void failFirstOwnershipRead(SeaTunnelServer standby, PipelineLocation pipeline) {
        var stores = standby.getEngineContext().getStateStores().authoritative();
        FinalCheckpointStateStore original = stores.finalCheckpointStore().orElseThrow();
        FinalCheckpointStateStore unreliable =
                Mockito.mock(
                        FinalCheckpointStateStore.class, AdditionalAnswers.delegatesTo(original));
        Mockito.doThrow(new IllegalStateException("Injected ownership read timeout"))
                .doAnswer(call -> original.get(pipeline))
                .when(unreliable)
                .get(pipeline);
        ReflectionUtils.setField(stores, "finalCheckpointStore", Optional.of(unreliable));
    }

    // With ownership unresolved a received report must not yet appear in the active task state.
    private static void observeReadyReport(
            JobMaster master, CheckpointManager manager, CountDownLatch received) {
        CheckpointManager relay =
                Mockito.mock(CheckpointManager.class, AdditionalAnswers.delegatesTo(manager));
        Mockito.doAnswer(
                        call -> {
                            TaskReportStatusOperation report = call.getArgument(0);
                            manager.reportedTask(report);
                            if (report.getStatus() == SeaTunnelTaskState.READY_START) {
                                received.countDown();
                            }
                            return null;
                        })
                .when(relay)
                .reportedTask(Mockito.any(TaskReportStatusOperation.class));
        ReflectionUtils.setField(master, "checkpointManager", relay);
    }

    /** Pause the promoted master's slot adoption or orphan release at a deterministic boundary. */
    private static final class TakeoverGate extends ResourceManagerFactory {
        private volatile long orphanJobId = -1;
        private volatile long startingJobId = -1;
        private final AtomicInteger attempts = new AtomicInteger();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CompletableFuture<Void> acknowledge = new CompletableFuture<>();

        @Override
        public ResourceManager createResourceManager(NodeEngine node, EngineConfig config) {
            if (orphanJobId == -1 && startingJobId == -1) {
                return super.createResourceManager(node, config);
            }
            return new StandaloneResourceManager(node, config) {
                @Override
                public boolean slotActiveCheck(SlotProfile slot) {
                    if (slot.getOwnerJobID() == startingJobId) {
                        entered.countDown();
                        acknowledge.orTimeout(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
                    }
                    return super.slotActiveCheck(slot);
                }

                @Override
                public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slot) {
                    if (jobId != orphanJobId) {
                        return super.releaseResource(jobId, slot);
                    }
                    if (attempts.incrementAndGet() == 1) {
                        CompletableFuture<Void> failed = new CompletableFuture<>();
                        failed.completeExceptionally(
                                new TimeoutException("Slot release timed out"));
                        return failed;
                    }
                    CompletableFuture<Void> released = super.releaseResource(jobId, slot);
                    entered.countDown();
                    return CompletableFuture.allOf(released, acknowledge);
                }
            };
        }
    }

    private static void reserveWithoutDeployment(HazelcastInstanceImpl master, long jobId)
            throws Exception {
        SlotProfile grant =
                getServer(master)
                        .getCoordinatorService()
                        .getResourceManager()
                        .applyResource(jobId, new ResourceProfile(), Collections.emptyMap())
                        .get(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Assertions.assertNotNull(grant);
        Assertions.assertEquals(jobId, grant.getOwnerJobID());
    }

    /** Before either task opens, the only async calls are the initial restore callbacks. */
    private static void holdInitialRestores(
            SeaTunnelServer worker, Queue<Runnable> restores, CountDownLatch release)
            throws Exception {
        TaskExecutionService tasks = worker.getTaskExecutionService();
        TaskExecutionService relay = installRelay(worker);
        Mockito.doAnswer(
                        call -> {
                            TaskGroupContext group = call.getArgument(0);
                            Runnable work = call.getArgument(1);
                            if (release.getCount() == 0) {
                                tasks.asyncExecuteFunction(group, work);
                            } else {
                                restores.add(() -> tasks.asyncExecuteFunction(group, work));
                            }
                            return null;
                        })
                .when(relay)
                .asyncExecuteFunction(
                        Mockito.any(TaskGroupContext.class), Mockito.any(Runnable.class));
    }

    /** Delay only the Worker-to-Master call. Real tasks, IPC, checkpoint and probe remain live. */
    private static void holdTerminalReports(
            SeaTunnelServer worker, Queue<TaskExecutionState> held, CountDownLatch release)
            throws Exception {
        TaskExecutionService tasks = worker.getTaskExecutionService();
        TaskExecutionService relay = installRelay(worker);
        Mockito.doAnswer(
                        call -> {
                            TaskExecutionState state = call.getArgument(1);
                            if (state.getExecutionState() == ExecutionState.FINISHED) {
                                held.add(state);
                                Assertions.assertTrue(
                                        release.await(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                            }
                            if (worker.getNodeEngine().isRunning()) {
                                tasks.notifyTaskStatusToMaster(call.getArgument(0), state);
                            }
                            return null;
                        })
                .when(relay)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
    }

    private static TaskExecutionService installRelay(SeaTunnelServer worker) throws Exception {
        TaskExecutionService relay =
                Mockito.mock(
                        TaskExecutionService.class,
                        AdditionalAnswers.delegatesTo(worker.getTaskExecutionService()));
        Field owner = SeaTunnelServer.class.getDeclaredField("taskExecutionService");
        owner.setAccessible(true);
        owner.set(worker, relay);
        return relay;
    }

    /** Both cases store the same real pipeline snapshot. Only one confirms the whole request. */
    private static void awaitSavepointHandover(
            HazelcastInstanceImpl active,
            HazelcastInstanceImpl standby,
            ClientJobProxy job,
            Queue<TaskExecutionState> held,
            CountDownLatch release,
            boolean confirmed)
            throws Exception {
        long id = job.getJobId();
        JobMaster owner = getServer(active).getCoordinatorService().getJobMaster(id);
        if (confirmed) {
            Assertions.assertTrue(owner.savePoint().get(60, TimeUnit.SECONDS));
        } else {
            // Stop exactly between the last pipeline's SUSPEND and the job-level decision.
            UUID request = UUID.randomUUID();
            owner.getPhysicalPlan().prepareSavepoint(request);
            owner.getPhysicalPlan().issueSavepoint(request);
            var responses = owner.getCheckpointManager().triggerSavePointsAndWaitComplete();
            Assertions.assertEquals(1, responses.length);
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.SUSPEND,
                    responses[0].get(60, TimeUnit.SECONDS).getCheckpointCoordinatorStatus());
        }
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .until(() -> held.size() == EXPECTED_TASK_GROUP_SLOTS);
        Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, job.getJobStatus());
        active.shutdown();
        awaitCoordinatorActive(standby, 60);
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .ignoreExceptions()
                .until(
                        () -> {
                            JobMaster next =
                                    getServer(standby).getCoordinatorService().getJobMaster(id);
                            return next != null && next.isSavepointInProgress()
                                    || (!confirmed && job.getJobStatus() == JobStatus.FAILED);
                        });
        release.countDown();
        awaitJobStatus(job, confirmed ? JobStatus.SAVEPOINT_DONE : JobStatus.FAILED);
        Assertions.assertEquals(EXPECTED_TASK_GROUP_SLOTS, held.size(), held::toString);
    }

    private static void awaitFinalHandover(
            HazelcastInstanceImpl active,
            HazelcastInstanceImpl standby,
            ClientJobProxy job,
            TaskExecutionService tasks,
            Queue<TaskExecutionState> held,
            Path killWriterFromProbe)
            throws Exception {
        long id = job.getJobId();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(() -> held.size() >= EXPECTED_TASK_GROUP_SLOTS);
        Map<TaskGroupLocation, Long> original =
                held.stream()
                        .collect(
                                Collectors.toMap(
                                        TaskExecutionState::getTaskGroupLocation,
                                        TaskExecutionState::getExecutionId));
        JobMaster old = getServer(active).getCoordinatorService().getJobMaster(id);
        Assertions.assertEquals(
                CheckpointCoordinatorStatus.FINISHED,
                old.getCheckpointManager()
                        .waitCheckpointCoordinatorComplete(1)
                        .get(30, TimeUnit.SECONDS)
                        .getCheckpointCoordinatorStatus());
        PipelineLocation pipeline = new PipelineLocation(id, 1);
        Assertions.assertEquals(
                FinalCheckpointStatus.CONFIRMED,
                getServer(active)
                        .getEngineContext()
                        .getStateStores()
                        .finalCheckpointStore()
                        .get(pipeline)
                        .getStatus());
        if (killWriterFromProbe != null) {
            // The worker, unlike its child JVM, must retain these unacknowledged receipts.
            String writer =
                    CheckpointIsolationProbeLog.read(killWriterFromProbe).stream()
                            .filter(e -> e.is(CheckpointIsolationProbeLog.WRITER))
                            .findFirst()
                            .orElseThrow()
                            .getDetail();
            long pid = Long.parseLong(writer.split(" pid=")[1].split(" ")[0]);
            ProcessHandle child =
                    ProcessHandle.current()
                            .children()
                            .filter(process -> process.pid() == pid)
                            .findFirst()
                            .orElseThrow();
            Assertions.assertTrue(child.destroyForcibly());
            child.onExit().get(15, TimeUnit.SECONDS);
        }
        active.shutdown();
        awaitCoordinatorActive(standby, 60);
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .ignoreExceptions()
                .until(
                        () -> {
                            JobMaster current =
                                    getServer(standby).getCoordinatorService().getJobMaster(id);
                            return current.getCheckpointManager()
                                    .getCheckpointCoordinator(1)
                                    .isCompleted();
                        });
        Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
        original.forEach(
                (group, execution) ->
                        Assertions.assertEquals(execution, tasks.probeTaskGroup(group)));
    }

    /**
     * Builds a node config that makes the dynamic-slot contract explicit instead of relying on the
     * module default: dynamic slots on and a fixed slot count far below the task-group count. In
     * dynamic mode the engine forces REJECT scheduling, so the job is submitted only after the
     * worker registered its capacity.
     */
    private static SeaTunnelConfig newSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(true);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        return config;
    }

    private static SeaTunnelServer getServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize,
                                        node.getCluster().getMembers().size(),
                                        "the split cluster must have every member joined"));
    }

    private static HazelcastInstanceImpl awaitActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        final HazelcastInstanceImpl[] activeMasterRef = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            activeMasterRef[0] =
                                    isCoordinatorActive(masterNode1)
                                            ? masterNode1
                                            : isCoordinatorActive(masterNode2) ? masterNode2 : null;
                            Assertions.assertNotNull(
                                    activeMasterRef[0],
                                    "one master must own the active coordinator");
                        });
        return activeMasterRef[0];
    }

    private static void awaitCoordinatorActive(
            HazelcastInstanceImpl masterNode, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(masterNode.getLifecycleService().isRunning());
                            Assertions.assertTrue(
                                    isCoordinatorActive(masterNode),
                                    "the standby master must become active after failover");
                        });
    }

    private static boolean isCoordinatorActive(HazelcastInstanceImpl node) {
        if (node == null || !node.getLifecycleService().isRunning()) {
            return false;
        }
        try {
            return getServer(node).getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException e) {
            return false;
        }
    }

    private static void awaitWorkerRegistered(HazelcastInstanceImpl masterNode) {
        SeaTunnelServer server = getServer(masterNode);
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        server.getCoordinatorService()
                                                .getResourceManager()
                                                .getRegisterWorker()
                                                .isEmpty(),
                                        "the worker must register with the active master before"
                                                + " the job is submitted"));
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "unexpected job status for job " + jobProxy.getJobId()));
    }

    private static long awaitCheckpointAtLeast(
            HazelcastInstanceImpl masterNode, long jobId, long minimumCheckpointId) {
        long[] observed = new long[1];
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            observed[0] = latestCompletedCheckpointId(masterNode, jobId);
                            Assertions.assertTrue(
                                    observed[0] >= minimumCheckpointId,
                                    "job "
                                            + jobId
                                            + " must complete checkpoint "
                                            + minimumCheckpointId
                                            + ", latest is "
                                            + observed[0]);
                        });
        return observed[0];
    }

    private static long awaitCheckpointAbove(
            HazelcastInstanceImpl masterNode, long jobId, long checkpointId) {
        return awaitCheckpointAtLeast(masterNode, jobId, checkpointId + 1);
    }

    private static long latestCompletedCheckpointId(HazelcastInstanceImpl masterNode, long jobId) {
        PipelineCheckpointOverview overview = getPipelineCheckpointOverview(masterNode, jobId);
        if (overview == null
                || overview.getLatestCompleted() == null
                || overview.getCounts() == null) {
            return -1L;
        }
        return overview.getLatestCompleted().getCheckpointId();
    }

    private static PipelineCheckpointOverview getPipelineCheckpointOverview(
            HazelcastInstanceImpl masterNode, long jobId) {
        CheckpointOverview overview =
                getServer(masterNode)
                        .getEngineContext()
                        .getStateStores()
                        .auxiliary()
                        .checkpointOverviewStateStore()
                        .get(jobId);
        return overview == null ? null : overview.getPipelines().get(1);
    }

    /**
     * Waits until the worker reports exactly {@code expected} assigned dynamic slots, all owned by
     * the job, and returns their ids. Reading through the waits keeps the observation off a raw
     * sleep and lets a slow deploy finish first.
     */
    private static Set<Integer> awaitAssignedDynamicSlots(
            SeaTunnelServer workerServer, long jobId, int expected) {
        Awaitility.await()
                .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Integer> slotIds = assignedDynamicSlots(workerServer);
                            Assertions.assertEquals(
                                    expected,
                                    slotIds.size(),
                                    "the job must own "
                                            + expected
                                            + " dynamic slots, currently "
                                            + slotIds);
                            assertSlotsOwnedBy(workerServer, jobId, slotIds);
                        });
        return assignedDynamicSlots(workerServer);
    }

    private static Set<Integer> assignedDynamicSlots(SeaTunnelServer workerServer) {
        SlotProfile[] assignedSlots =
                workerServer.getSlotService().getWorkerProfile().getAssignedSlots();
        if (assignedSlots == null) {
            return new TreeSet<>();
        }
        return Arrays.stream(assignedSlots)
                .map(SlotProfile::getSlotID)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static void assertSlotsOwnedBy(
            SeaTunnelServer workerServer, long jobId, Set<Integer> expectedSlotIds) {
        SlotProfile[] assignedSlots =
                workerServer.getSlotService().getWorkerProfile().getAssignedSlots();
        Assertions.assertNotNull(assignedSlots, "the worker must report its assigned slots");
        Assertions.assertEquals(
                expectedSlotIds.size(),
                assignedSlots.length,
                "the worker must report exactly the job's dynamic slots, got "
                        + Arrays.toString(assignedSlots));
        Set<Integer> seen = new TreeSet<>();
        for (SlotProfile slot : assignedSlots) {
            Assertions.assertEquals(
                    jobId,
                    slot.getOwnerJobID(),
                    "a dynamic slot must be owned by the running job, got " + slot);
            Assertions.assertTrue(
                    seen.add(slot.getSlotID()),
                    "the worker handed out the same dynamic slot twice: " + slot);
        }
        Assertions.assertEquals(expectedSlotIds, seen);
    }

    /**
     * Asserts the job's slot ownership record persisted for the restore points at exactly the
     * observed slot ids, one per task group.
     */
    private static Map<TaskGroupLocation, SlotProfile> assertOwnedSlots(
            HazelcastInstanceImpl node,
            SeaTunnelServer workerServer,
            long jobId,
            Set<Integer> expectedSlotIds) {
        assertSlotsOwnedBy(workerServer, jobId, expectedSlotIds);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfiles =
                node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        Map<TaskGroupLocation, SlotProfile> jobSlots =
                ownedSlotProfiles.entrySet().stream()
                        .filter(entry -> entry.getKey().getJobId() == jobId)
                        .flatMap(entry -> entry.getValue().entrySet().stream())
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Assertions.assertEquals(
                EXPECTED_TASK_GROUP_SLOTS,
                jobSlots.size(),
                "the job must record exactly one owned slot per task group, got " + jobSlots);
        Set<Integer> ownedSlotIds =
                jobSlots.values().stream()
                        .map(SlotProfile::getSlotID)
                        .collect(Collectors.toCollection(TreeSet::new));
        Assertions.assertEquals(
                expectedSlotIds,
                ownedSlotIds,
                "the persisted ownership record must point at the adopted dynamic slots");
        return jobSlots;
    }

    private static void assertNoFixedSlots(SeaTunnelServer workerServer) {
        SlotProfile[] unassignedSlots =
                workerServer.getSlotService().getWorkerProfile().getUnassignedSlots();
        Assertions.assertTrue(
                unassignedSlots == null || unassignedSlots.length == 0,
                "dynamic-slot mode must not keep or recycle a fixed slot pool, but the worker"
                        + " reports "
                        + Arrays.toString(unassignedSlots));
    }

    private static void awaitNoAssignedSlots(SeaTunnelServer workerServer) {
        Awaitility.await()
                .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Integer> assigned = assignedDynamicSlots(workerServer);
                            Assertions.assertTrue(
                                    assigned.isEmpty(),
                                    "cancelling the restored job must release every dynamic slot,"
                                            + " left "
                                            + assigned);
                        });
    }

    private static void awaitNoOwnershipRecord(HazelcastInstanceImpl node, long jobId) {
        IMap<PipelineLocation, Map<?, SlotProfile>> ownedSlotProfiles =
                node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        Awaitility.await()
                .atMost(SLOT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Long> ownedJobIds =
                                    ownedSlotProfiles.keySet().stream()
                                            .map(PipelineLocation::getJobId)
                                            .collect(Collectors.toCollection(TreeSet::new));
                            Assertions.assertFalse(
                                    ownedJobIds.contains(jobId),
                                    "a cancelled job must not keep a slot ownership record, owned"
                                            + " job ids: "
                                            + ownedJobIds);
                        });
    }

    private static void awaitJobMasterReleased(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer server = getServer(masterNode);
                            JobMaster jobMaster =
                                    server.getCoordinatorService().getJobMaster(jobId);
                            Assertions.assertNull(
                                    jobMaster, "a cancelled job must release its job master");
                        });
    }
}
