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
import org.apache.seatunnel.engine.e2e.saturatedslotrestore.SaturatedSlotProbe;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Guards that a pipeline can be restored in place while its job already owns the <b>entire</b>
 * fixed-slot pool of the cluster.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> In fixed-slot mode a slot is not a
 * soft claim: the worker owns exactly {@code slot-num} slots and refuses every request once they
 * are all assigned. A parallel-1 streaming pipeline needs two of them (the split-enumerator task
 * group plus the chained source/sink task group). When one task group fails recoverably, {@code
 * SubPlan#stateProcess} has to bring the pipeline back without any spare capacity: the failing
 * pipeline's allocation has to return to the pool before the restore re-applies for it, otherwise
 * the restore request is rejected by the very pool the job is still holding and the job burns its
 * {@code job.retry.times} budget on allocation failures instead of on the real failure. Slot
 * release ordering in the restore path is exactly the kind of code that a refactor can break
 * silently: the job stays {@code RUNNING}, no data assertion changes, and the only symptom is that
 * the restored task never starts.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SeaTunnelSlotIT} only asserts that
 * a job which cannot get slots is rejected or released after a failed submission; it never restores
 * a pipeline. {@code SplitClusterFaultToleranceIT} restores after a node loss, where the whole
 * worker's slots are gone and the master re-applies on a different member, so release ordering
 * inside one pipeline is not exercised. The in-place restore tests of this package run with the
 * module's default (dynamic-slot) configuration, which never rejects a request for lack of
 * capacity, so they pass even if the failing pipeline's slots were never handed back. {@code
 * ClusterFaultToleranceTwoPipelineIT} and the sibling tests concentrate on the finished or failed
 * <i>sibling</i>, not on whether the failed pipeline itself can be rescheduled.
 *
 * <p><b>What this test proves.</b> A single STREAMING {@code FakeSource -> probe sink} pipeline
 * runs on a cluster whose only worker has two fixed slots, so the job occupies the complete pool.
 * After several completed checkpoints the sink throws once from {@code write()}. The contract is:
 *
 * <ol>
 *   <li>before the failure the job owns both slots and the worker reports no unassigned heap, so
 *       the pool is provably saturated;
 *   <li>the job-level status never leaves {@code RUNNING} while the pipeline is failing and being
 *       restored, and no other job is involved to take the slots;
 *   <li>the pipeline is restored exactly <b>once</b> ({@code pipelineRestoreNum == 1}) and the
 *       restored writer receives a non-empty checkpoint state that was snapshotted before the
 *       failure, so the pipeline really resumed from a checkpoint instead of being redeployed from
 *       scratch;
 *   <li>the restored pipeline re-acquires both slots, keeps consuming rows, and the worker never
 *       reports more assigned slots than the pool has;
 *   <li>cancelling the job releases every slot so the pool is completely free again.
 * </ol>
 */
@Slf4j
public class SaturatedSlotPoolRestoreIT {

    /** Test conf with one STREAMING FakeSource -> probe sink pipeline. */
    private static final String TEMPLATE_CONF =
            "saturated-slot-restore/stream_fake_to_probe_sink.conf";

    /**
     * Fixed slots of the only worker. That is exactly what the job under test needs: one
     * split-enumerator task group plus one chained source/sink task group for parallelism 1. The
     * probe sink is an {@code AbstractSimpleSink}, so there is no committer task group.
     */
    private static final int POOL_SIZE = 2;

    /** Completed checkpoints the sink must have snapshotted before the test injects the failure. */
    private static final int SNAPSHOTS_BEFORE_FAILURE = 4;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;
    private static final long RESTORE_TIMEOUT_SECONDS = 120L;

    @Test
    public void testInPlaceRestoreWithSaturatedFixedSlotPool() throws Exception {
        String testCaseName = "testInPlaceRestoreWithSaturatedFixedSlotPool";
        String testClusterName = "SaturatedSlotPoolRestoreIT_" + System.currentTimeMillis();
        String probeKey = "saturated-slot-probe-" + System.nanoTime();
        Path confFile =
                Paths.get("/tmp/test_conf", testCaseName + "-" + System.nanoTime() + ".conf");
        Files.createDirectories(confFile.getParent());

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        RestoreWindowSampler sampler = null;
        try {
            Map<String, String> values = new HashMap<>();
            values.put("probe_key", probeKey);
            TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, values, confFile.toString());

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
            engineClient = new SeaTunnelClient(clientConfig);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            job =
                    engineClient
                            .createExecutionContext(confFile.toString(), jobConfig, masterConfig)
                            .execute();
            long jobId = job.getJobId();

            awaitJobStatus(job, JobStatus.RUNNING);

            // Precondition: the job owns the whole fixed pool. If it owned less, a restore that
            // forgot to release its previous allocation could still find spare capacity and the
            // test would silently stop guarding the contract.
            awaitSaturatedPool(workerNode);
            SaturatedSlotProbe.Recorder recorder = SaturatedSlotProbe.recorder(probeKey);

            // Wait until the pipeline has snapshotted several checkpoints. Every snapshot is the
            // writer state of one checkpoint; at least one of them is necessarily stored before
            // the failure below, which is what the restore can resume from.
            awaitSnapshotCount(recorder, SNAPSHOTS_BEFORE_FAILURE);

            // The pool can be fully assigned while the sink is still initializing, so check the
            // writer count only after the first writer has taken snapshots.
            Assertions.assertEquals(
                    1,
                    recorder.openCount(),
                    "The pipeline must start with exactly one writer before the injected failure");

            // Sample the live slot pool and the job-level status across the failure and restore
            // window. Reading the worker's slot service directly (instead of the master's
            // heartbeat view) makes transient over-allocation impossible to miss.
            sampler = new RestoreWindowSampler(masterNode, workerNode, jobId);
            sampler.start();

            // Keep the actual objects returned locally. Copying the tokens would hide aliasing.
            Map<Integer, SlotProfile> originalAssignments = new HashMap<>();
            for (SlotProfile slot : liveWorkerProfile(workerNode).getAssignedSlots()) {
                originalAssignments.put(slot.getSlotID(), slot);
            }
            Assertions.assertEquals(POOL_SIZE, originalAssignments.size());
            TaskGroupLocation group =
                    jobMaster(masterNode, jobId)
                            .getPhysicalPlan()
                            .getPipelineList()
                            .get(0)
                            .getPhysicalVertexList()
                            .get(0)
                            .getTaskGroupLocation();
            TaskExecutionService tasks = seaTunnelServer(workerNode).getTaskExecutionService();
            long failedExecution = tasks.getActiveExecutionContext(group).getExecutionId();
            CancelTaskOperation delayedCancel = new CancelTaskOperation(group, failedExecution);
            recorder.arm();
            awaitFailure(recorder);
            awaitRestoredWriter(recorder);

            List<Long> restoredRows = recorder.restoredRows();
            Assertions.assertEquals(
                    2,
                    recorder.openCount(),
                    "The recovered pipeline must be opened exactly twice (initial + restore), but"
                            + " the writer open log is "
                            + restoredRows);
            long restoredRowCount = restoredRows.get(1);
            Assertions.assertTrue(
                    restoredRowCount > 0,
                    "The restored writer must resume from a non-empty checkpoint state, but it was"
                            + " opened with 0 rows");
            List<Long> rowsOfPreFailureSnapshots =
                    recorder.snapshotsBeforeFailure().stream()
                            .map(SaturatedSlotProbe.Snapshot::getRows)
                            .collect(Collectors.toList());
            Assertions.assertTrue(
                    rowsOfPreFailureSnapshots.contains(restoredRowCount),
                    "The restored row count must be the state of a checkpoint that was snapshotted"
                            + " before the failure, but got "
                            + restoredRowCount
                            + " and the pre-failure snapshots were "
                            + rowsOfPreFailureSnapshots);
            Assertions.assertTrue(
                    restoredRowCount <= recorder.failures().get(0),
                    "The restored writer cannot resume after the rows written at failure time:"
                            + " restored="
                            + restoredRowCount
                            + ", rowsAtFailure="
                            + recorder.failures().get(0));

            // A pipeline that needed more capacity than it released would either fail its restore
            // attempt or be left without a task. One restore attempt plus a running writer proves
            // the failing pipeline's allocation returned to the pool first and was reused.
            Assertions.assertEquals(
                    1,
                    pipelineRestoreNum(masterNode, jobId),
                    "Exactly one in-place restore attempt must be spent on the injected failure");
            awaitJobStatus(job, JobStatus.RUNNING);
            awaitSaturatedPool(workerNode);

            // Replay a lost terminal acknowledgement through the real thread worker and RPC.
            // The replacement must keep its slot and keep writing after the old FAILED arrives.
            long replacement = tasks.getActiveExecutionContext(group).getExecutionId();
            Assertions.assertNotEquals(failedExecution, replacement);
            NodeEngineUtil.sendOperationToMemberNode(
                            masterNode.node.getNodeEngine(),
                            delayedCancel,
                            workerNode.getCluster().getLocalMember().getAddress())
                    .get(30, TimeUnit.SECONDS);
            Method report =
                    TaskExecutionService.class.getDeclaredMethod(
                            "reportCompletion", long.class, TaskExecutionState.class);
            report.setAccessible(true);
            report.invoke(
                    tasks,
                    failedExecution,
                    new TaskExecutionState(group, ExecutionState.FAILED, "late failure"));
            Assertions.assertEquals(
                    replacement, tasks.getActiveExecutionContext(group).getExecutionId());
            Assertions.assertEquals(
                    POOL_SIZE, liveWorkerProfile(workerNode).getAssignedSlots().length);

            // Replaying an old token must leave the new assignment intact, even for the same job.
            SlotService slots = seaTunnelServer(workerNode).getSlotService();
            for (SlotProfile current : liveWorkerProfile(workerNode).getAssignedSlots()) {
                SlotProfile original = originalAssignments.get(current.getSlotID());
                Assertions.assertNotNull(original);
                Assertions.assertNotEquals(original.getSequence(), current.getSequence());
                Assertions.assertThrows(
                        WrongTargetSlotException.class, () -> slots.getSlotContext(original));
                Assertions.assertThrows(
                        WrongTargetSlotException.class, () -> slots.releaseSlot(jobId, original));
                Assertions.assertNotNull(slots.getSlotContext(current));
            }

            // The restored pipeline is alive: it keeps writing rows beyond the restored state.
            awaitRowsBeyond(recorder, restoredRowCount + 20);

            sampler.stop();
            sampler.assertNoAnomalies();

            job.cancelJob();
            awaitJobStatus(job, JobStatus.CANCELED);
            awaitEmptyPool(workerNode);
            log.warn(
                    "Job {} restored its pipeline from checkpoint state {} with the whole fixed"
                            + " pool owned",
                    jobId,
                    restoredRowCount);
            job = null;
        } finally {
            final ClientJobProxy jobToCancel = job;
            cleanupQuietly(
                    "cancel job",
                    () -> {
                        if (jobToCancel != null) {
                            jobToCancel.cancelJob();
                        }
                    });
            final RestoreWindowSampler samplerToStop = sampler;
            cleanupQuietly(
                    "stop restore window sampler",
                    () -> {
                        if (samplerToStop != null) {
                            samplerToStop.stop();
                        }
                    });
            final SeaTunnelClient clientToClose = engineClient;
            cleanupQuietly(
                    "close engine client",
                    () -> {
                        if (clientToClose != null) {
                            clientToClose.close();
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
            SaturatedSlotProbe.remove(probeKey);
            cleanupQuietly("delete test conf", () -> Files.deleteIfExists(confFile));
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots are the whole contract of this test: the worker must refuse requests once its
        // pool is handed out, so a restore that does not release its previous allocation cannot
        // borrow capacity from anywhere.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(POOL_SIZE);
        // The job must be admitted as soon as its slots are free; a REJECT scheduler would fail the
        // restore attempt instead of queueing it, which is a different contract.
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

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected status for job " + job.getJobId()));
    }

    private static void awaitSnapshotCount(
            SaturatedSlotProbe.Recorder recorder, int expectedSnapshots) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.snapshots().size() >= expectedSnapshots,
                                        "The pipeline must checkpoint at least "
                                                + expectedSnapshots
                                                + " times before the failure, but snapshots were "
                                                + recorder.snapshots()));
    }

    private static void awaitFailure(SaturatedSlotProbe.Recorder recorder) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        recorder.failures().size(),
                                        "The armed sink must fail exactly once"));
    }

    private static void awaitRestoredWriter(SaturatedSlotProbe.Recorder recorder) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        2,
                                        recorder.openCount(),
                                        "The failed pipeline must be restored in place; writer"
                                                + " opens so far: "
                                                + recorder.restoredRows()));
    }

    private static void awaitRowsBeyond(SaturatedSlotProbe.Recorder recorder, long expectedRows) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.currentRows() > expectedRows,
                                        "The restored pipeline must keep consuming rows beyond"
                                                + " the restored state; current rows "
                                                + recorder.currentRows()
                                                + ", expected more than "
                                                + expectedRows));
    }

    /** Asserts that one job owns all {@link #POOL_SIZE} slots and no heap is left unassigned. */
    private static void awaitSaturatedPool(HazelcastInstanceImpl worker) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(worker);
                            Assertions.assertEquals(
                                    POOL_SIZE,
                                    profile.getAssignedSlots().length,
                                    "The fixed pool must be fully assigned");
                            Assertions.assertEquals(
                                    0,
                                    profile.getUnassignedSlots().length,
                                    "No fixed slot may stay unassigned while the job holds the"
                                            + " whole pool");
                            Assertions.assertEquals(
                                    0L,
                                    profile.getUnassignedResource().getHeapMemory().getBytes(),
                                    "The pool must have no unassigned heap left: "
                                            + profile.getUnassignedResource());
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
                                    "A canceled job must release every fixed slot: "
                                            + profile.getAssignedSlots().length
                                            + " still assigned");
                            Assertions.assertEquals(
                                    POOL_SIZE,
                                    profile.getUnassignedSlots().length,
                                    "Every fixed slot must be back in the pool");
                            Assertions.assertEquals(
                                    profile.getProfile().getHeapMemory().getBytes(),
                                    profile.getUnassignedResource().getHeapMemory().getBytes(),
                                    "The pool must report its whole heap as unassigned again");
                        });
    }

    private static int pipelineRestoreNum(HazelcastInstanceImpl master, long jobId) {
        JobMaster jobMaster = jobMaster(master, jobId);
        Assertions.assertNotNull(jobMaster, "The job master of " + jobId + " is gone");
        Assertions.assertFalse(
                jobMaster.getPhysicalPlan().getPipelineList().isEmpty(), "The job has no pipeline");
        return jobMaster.getPhysicalPlan().getPipelineList().get(0).getPipelineRestoreNum();
    }

    private static JobMaster jobMaster(HazelcastInstanceImpl master, long jobId) {
        return seaTunnelServer(master).getCoordinatorService().getJobMaster(jobId);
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

    /**
     * Samples the live fixed pool and the job-level status while the pipeline fails and is
     * restored. Both are read in memory, so a 25 ms interval costs nothing but cannot miss a slot
     * or status change that lasts longer than one poll.
     */
    private static final class RestoreWindowSampler {

        private static final long SAMPLE_INTERVAL_MILLIS = 25L;

        private final HazelcastInstanceImpl master;
        private final HazelcastInstanceImpl worker;
        private final long jobId;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final List<String> anomalies = new CopyOnWriteArrayList<>();
        private final AtomicLong samples = new AtomicLong();
        private Thread thread;

        RestoreWindowSampler(
                HazelcastInstanceImpl master, HazelcastInstanceImpl worker, long jobId) {
            this.master = master;
            this.worker = worker;
            this.jobId = jobId;
        }

        void start() {
            thread =
                    new Thread(
                            () -> {
                                while (running.get()) {
                                    sample();
                                    try {
                                        Thread.sleep(SAMPLE_INTERVAL_MILLIS);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        return;
                                    }
                                }
                            },
                            "SaturatedSlotPoolRestoreIT-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        void stop() {
            running.set(false);
            if (thread != null) {
                thread.interrupt();
                try {
                    thread.join(TimeUnit.SECONDS.toMillis(5));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                thread = null;
            }
        }

        void assertNoAnomalies() {
            Assertions.assertTrue(
                    samples.get() > 0, "The restore window sampler did not observe the pipeline");
            Assertions.assertTrue(
                    anomalies.isEmpty(),
                    "The job must stay RUNNING and never exceed its slot pool while a pipeline is"
                            + " restored, but observed: "
                            + anomalies);
        }

        private void sample() {
            try {
                WorkerProfile profile =
                        ((DefaultSlotService) seaTunnelServer(worker).getSlotService())
                                .getWorkerProfile();
                int assigned = profile.getAssignedSlots().length;
                if (assigned > POOL_SIZE) {
                    anomalies.add(
                            "assigned slots exceeded the pool: " + assigned + "/" + POOL_SIZE);
                }
                if (profile.getUnassignedResource().getHeapMemory().getBytes() < 0L) {
                    anomalies.add(
                            "unassigned heap became negative: "
                                    + profile.getUnassignedResource().getHeapMemory().getBytes());
                }
                JobMaster jobMaster = jobMaster(master, jobId);
                if (jobMaster != null) {
                    JobStatus status = jobMaster.getJobStatus();
                    if (status != null && status != JobStatus.RUNNING) {
                        anomalies.add("job status left RUNNING: " + status);
                    }
                }
                samples.incrementAndGet();
            } catch (Throwable t) {
                anomalies.add("sampling failed: " + t);
            }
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
