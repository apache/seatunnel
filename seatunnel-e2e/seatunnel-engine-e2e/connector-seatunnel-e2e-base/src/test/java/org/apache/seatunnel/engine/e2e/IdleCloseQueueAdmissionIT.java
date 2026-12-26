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
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Guards the engine contract that a slot released by an idle-closed reader of a <em>running</em>
 * job is reusable capacity for the pending-job queue.
 *
 * <p>An idle-closed reader ends through a checkpoint handshake: the coordinator marks the drained
 * reader in {@code readyToCloseIdleTask}, the barrier of the next checkpoint carries it, the reader
 * task finishes, and its fixed slot is returned to the worker's pool while the job keeps running
 * with its remaining tasks. That release is a different path from the terminal one: nothing about
 * the job ends, so the capacity only becomes useful if the pending-job scheduler keeps
 * re-evaluating the queue against the worker's live slot accounting and admits a waiter into
 * exactly the freed slots without overcommitting the rest of the holder's task groups.
 *
 * <p>This boundary has real regression risk because it composes the two historically fragile
 * resource paths of the engine. Slot accounting around finished task groups was wrong before (a
 * master failover used to re-request slots for task groups that had already finished,
 * apache/seatunnel#13634), and the queue admission around partial grants was wrong before (a queued
 * job's pre-apply used to leak the slots it had temporarily obtained, which starved the queue
 * permanently). A regression in either direction is invisible to the job statuses alone: the holder
 * still reports a healthy {@code RUNNING}, the waiter still reports a valid {@code PENDING}, and
 * only the cluster's usable capacity silently erodes, leaving queued jobs pending on a partly idle
 * cluster.
 *
 * <p>Existing coverage does not reach it. {@code CheckpointCoordinatorFailoverIT} closes an idle
 * reader and asserts the released slot stays free, but nothing ever competes for that slot, so the
 * release is never proven to be capacity another job can be scheduled into. {@code
 * WaitStrategyQueuedJobHandoffIT} admits waiters only after the holder reaches a terminal state,
 * and {@code FinishedPipelineSlotReleaseIT} releases at pipeline granularity when a whole pipeline
 * of a multi-pipeline job finishes; the idle-close release of a single task group inside a
 * still-running pipeline is the part neither exercises, and it is the path that regressed before
 * (apache/seatunnel#13634). {@code SeaTunnelSlotIT} covers rejection and post-failure release, and
 * {@code PendingJobWorkerJoinAdmissionIT} covers admission when a <em>new worker joins</em>, which
 * is capacity growth rather than release.
 *
 * <p>The cluster is one in-JVM master plus a dedicated worker with six fixed slots (dynamic slot
 * disabled, {@code WAIT} strategy). The holder is a streaming job with parallelism four - four
 * reader/writer groups, an enumerator and a LocalFile committer - so it occupies all six slots. The
 * waiter is a batch job with parallelism one - a reader/writer group, an enumerator and a committer
 * - so it needs exactly the three slots that three idle-closed readers free. The test closes three
 * of the holder's four readers one at a time through the real idle-close handshake, keeps the
 * fourth reader running, and requires that: the waiter stays queued while only two slots are free;
 * after the third reader closes, the waiter is admitted and runs to {@code FINISHED} with its full
 * output while the holder stays {@code RUNNING} and keeps checkpointing on its remaining tasks; the
 * worker's assigned-slot count is exactly the live task groups at every step; and after the holder
 * is cancelled every slot is back in the pool.
 */
@Slf4j
public class IdleCloseQueueAdmissionIT {

    private static final String CONF_TEMPLATE_FILE =
            "fake_to_localfile_idle_close_admission_template.conf";

    /** Placeholder values of the shared job template. */
    private static final String DYNAMIC_JOB_MODE = "dynamic_job_mode";

    private static final String DYNAMIC_PARALLELISM = "dynamic_parallelism";

    private static final String DYNAMIC_OUTPUT_PATH = "dynamic_output_path";

    /** Four reader/writer groups, an enumerator and a LocalFile committer. */
    private static final int HOLDER_PARALLELISM = 4;

    /** A reader/writer group, an enumerator and a committer. */
    private static final int WAITER_PARALLELISM = 1;

    /** Total fixed slots of the worker: exactly the holder's six task groups. */
    private static final int SLOT_NUM = 6;

    /** Rows each FakeSource reader emits before it drains. */
    private static final int ROWS_PER_READER = 10;

    /** Readers of the holder that are closed through the idle-close handshake. */
    private static final int CLOSED_READERS = 3;

    /** Generous bound for job state transitions on slow CI runners. */
    private static final long STATE_TIMEOUT_SECONDS = 180;

    /**
     * Window during which the waiter must stay queued after two readers closed: it is longer than
     * the three-second retry period of the pending-job scheduler, so a scheduler that wrongly
     * admits the waiter into insufficient capacity is caught here.
     */
    private static final long INSUFFICIENT_CAPACITY_WINDOW_SECONDS = 8;

    private static final long POLL_INTERVAL_MILLIS = 200L;

    /** Bound for the final cancellation of the holder. */
    private static final long CLEANUP_CANCEL_TIMEOUT_SECONDS = 60;

    @Test
    public void testIdleClosedReaderSlotAdmitsQueuedJob() throws Exception {
        String testCaseName = "testIdleClosedReaderSlotAdmitsQueuedJob";
        String clusterName = "IdleCloseQueueAdmissionIT_" + System.currentTimeMillis();
        Path holderOutput = Files.createTempDirectory("idle-close-admission-holder-");
        Path waiterOutput = Files.createTempDirectory("idle-close-admission-waiter-");
        Path clusterCheckpointDir = Files.createTempDirectory("idle-close-admission-checkpoints-");

        DeployMode previousDeployMode = Common.getDeployMode();

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy holder = null;
        Long holderJobId = null;
        try {
            SeaTunnelConfig masterConfig =
                    getSeaTunnelConfig(clusterName, clusterCheckpointDir, SLOT_NUM);
            SeaTunnelConfig workerConfig =
                    getSeaTunnelConfig(clusterName, clusterCheckpointDir, SLOT_NUM);

            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);

            HazelcastInstanceImpl finalMaster = masterNode;
            final HazelcastInstanceImpl finalWorker = workerNode;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalMaster.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            final SeaTunnelClient finalClient = engineClient;

            // 1. The holder takes every fixed slot of the worker and drains its readers: every
            //    reader emitted its rows, so each of them can be idle-closed afterwards.
            JobConfig holderJobConfig = new JobConfig();
            holderJobConfig.setName(testCaseName + "-holder");
            holder =
                    engineClient
                            .createExecutionContext(
                                    renderJobConf(
                                            testCaseName + "-holder",
                                            "STREAMING",
                                            HOLDER_PARALLELISM,
                                            holderOutput),
                                    holderJobConfig,
                                    masterConfig)
                            .execute();
            holderJobId = holder.getJobId();
            final ClientJobProxy holderJob = holder;
            final long finalHolderJobId = holderJobId;
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, holderJob.getJobStatus());
                                Assertions.assertEquals(
                                        HOLDER_PARALLELISM * ROWS_PER_READER,
                                        FileUtils.getFileLineNumberFromDir(holderOutput.toString()),
                                        "the holder must have written every reader's rows before"
                                                + " its readers are idle-closed");
                                Assertions.assertEquals(
                                        SLOT_NUM,
                                        assignedSlots(finalWorker),
                                        "the holder alone must occupy every fixed slot");
                            });
            final long holderBaselineCheckpointId =
                    latestCheckpointId(finalClient, finalHolderJobId);
            Assertions.assertTrue(
                    holderBaselineCheckpointId > 0,
                    "the holder must have completed a periodic checkpoint before any reader is"
                            + " idle-closed");

            // 2. The waiter needs exactly the three slots that three idle-closed readers free. It
            //    is submitted into the full cluster and must stay queued.
            JobConfig waiterJobConfig = new JobConfig();
            waiterJobConfig.setName(testCaseName + "-waiter");
            ClientJobProxy waiter =
                    engineClient
                            .createExecutionContext(
                                    renderJobConf(
                                            testCaseName + "-waiter",
                                            "BATCH",
                                            WAITER_PARALLELISM,
                                            waiterOutput),
                                    waiterJobConfig,
                                    masterConfig)
                            .execute();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.PENDING,
                                        waiter.getJobStatus(),
                                        "the waiter must be queued while the holder occupies"
                                                + " every slot");
                                Assertions.assertEquals(
                                        1,
                                        pendingJobCount(finalMaster),
                                        "the waiter must be counted as pending");
                            });
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            SLOT_NUM,
                                            assignedSlots(finalWorker),
                                            "a queued job must not hold any slot"));

            // 3. Close three of the holder's four readers, one at a time, through the real
            //    idle-close checkpoint handshake. Each close must finish the reader task, release
            //    exactly its slot, and leave the holder running.
            JobMaster holderMaster = getJobMaster(finalMaster, finalHolderJobId);
            List<PhysicalVertex> readerVertices =
                    holderMaster.getPhysicalPlan().getPipelineList().get(0).getPhysicalVertexList()
                            .stream()
                            .filter(
                                    vertex ->
                                            vertex.getTaskGroup().getTasks().stream()
                                                    .anyMatch(
                                                            SourceSeaTunnelTask.class::isInstance))
                            .collect(Collectors.toList());
            Assertions.assertEquals(
                    HOLDER_PARALLELISM,
                    readerVertices.size(),
                    "the holder must have one reader/writer group per parallelism");
            for (int i = 0; i < CLOSED_READERS; i++) {
                PhysicalVertex readerToClose = readerVertices.get(i);
                final int expectedAssignedAfterClose = SLOT_NUM - (i + 1);
                SourceSeaTunnelTask<?, ?> sourceTask =
                        (SourceSeaTunnelTask<?, ?>)
                                readerToClose.getTaskGroup().getTasks().stream()
                                        .filter(SourceSeaTunnelTask.class::isInstance)
                                        .findFirst()
                                        .orElseThrow(
                                                () ->
                                                        new IllegalStateException(
                                                                "Missing source reader task"));
                holderMaster
                        .getCheckpointManager()
                        .readyToCloseIdleTask(sourceTask.getTaskLocation());
                Awaitility.await()
                        .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                        .untilAsserted(
                                () -> {
                                    Assertions.assertEquals(
                                            ExecutionState.FINISHED,
                                            readerToClose.getExecutionState(),
                                            "the idle-closed reader must finish");
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING,
                                            holderJob.getJobStatus(),
                                            "the holder must keep running while its reader is"
                                                    + " idle-closed");
                                    Assertions.assertEquals(
                                            expectedAssignedAfterClose,
                                            assignedSlots(finalWorker),
                                            "the idle-closed reader must release exactly its"
                                                    + " slot");
                                });
                if (i == CLOSED_READERS - 2) {
                    // Two slots are free but the waiter needs three: it must stay queued for
                    // longer than the pending-job scheduler's retry period, so a scheduler that
                    // admits a job into insufficient capacity is caught here.
                    long deadline =
                            System.nanoTime()
                                    + TimeUnit.SECONDS.toNanos(
                                            INSUFFICIENT_CAPACITY_WINDOW_SECONDS);
                    while (System.nanoTime() < deadline) {
                        Assertions.assertEquals(
                                JobStatus.PENDING,
                                waiter.getJobStatus(),
                                "the waiter needs three slots and must stay queued while only"
                                        + " two are free");
                        Thread.sleep(POLL_INTERVAL_MILLIS);
                    }
                    Awaitility.await()
                            .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                            .untilAsserted(
                                    () ->
                                            Assertions.assertEquals(
                                                    expectedAssignedAfterClose,
                                                    assignedSlots(finalWorker),
                                                    "the partial pre-apply of the queued waiter"
                                                            + " must return its temporarily"
                                                            + " granted slots"));
                }
            }

            // WARN on purpose: the module's test logging keeps the root logger at WARN, and these
            // counts are the evidence of the boundary that was reached.
            log.warn(
                    "Closed {} of {} readers of holder job {}; {} of {} slots are free while the"
                            + " holder still runs",
                    CLOSED_READERS,
                    HOLDER_PARALLELISM,
                    finalHolderJobId,
                    CLOSED_READERS,
                    SLOT_NUM);
            // The wall-clock moment the closes are known complete. Step 5 compares the trigger
            // timestamp of the holder's next checkpoint against it, so a checkpoint that was
            // already in flight before the first reader closed cannot satisfy the progress
            // assertion.
            final long idleClosesCompletedAt = System.currentTimeMillis();

            // 4. The three freed slots must admit the queued waiter. It is a batch job, so it must
            //    run to FINISHED with its full output, while the holder keeps its three remaining
            //    task groups and stays RUNNING.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.FINISHED,
                                            waiter.getJobStatus(),
                                            "the waiter must be admitted into the slots freed by"
                                                    + " the idle-closed readers and finish"));
            Assertions.assertEquals(
                    WAITER_PARALLELISM * ROWS_PER_READER,
                    FileUtils.getFileLineNumberFromDir(waiterOutput.toString()),
                    "the admitted waiter must have really executed and written its rows");
            Assertions.assertEquals(
                    0,
                    pendingJobCount(masterNode),
                    "the admitted waiter must leave the pending queue");
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            SLOT_NUM - CLOSED_READERS,
                                            assignedSlots(finalWorker),
                                            "after the waiter finished, only the holder's"
                                                    + " remaining task groups may hold slots"));
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    holderJob.getJobStatus(),
                    "the holder must still be running after the waiter ran in its freed slots");

            // 5. The holder must keep checkpointing on its reduced task set while and after the
            //    waiter used the freed capacity. The trigger timestamp of the awaited checkpoint
            //    must postdate the completed closes, so a checkpoint that was already in flight
            //    before the first reader closed cannot satisfy the progress assertion.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        latestCheckpointId(finalClient, finalHolderJobId)
                                                > holderBaselineCheckpointId,
                                        "the holder must complete new checkpoints after its"
                                                + " readers were idle-closed");
                                Assertions.assertTrue(
                                        latestCheckpointTriggerTimestamp(
                                                        finalClient, finalHolderJobId)
                                                > idleClosesCompletedAt,
                                        "the holder must trigger a new checkpoint after its"
                                                + " readers were idle-closed");
                            });

            // 6. Cancelling the holder must return the last slots to the pool.
            cancelJobBounded(engineClient, finalHolderJobId);
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        holderJob.getJobStatus(),
                                        "the holder must reach a terminal state after the cancel"
                                                + " request");
                                Assertions.assertEquals(
                                        0,
                                        assignedSlots(finalWorker),
                                        "every fixed slot must be back in the pool after the"
                                                + " holder is cancelled");
                            });
        } finally {
            restoreDeployModeQuietly(previousDeployMode);
            if (holderJobId != null && engineClient != null) {
                cancelJobQuietly(engineClient, holderJobId);
            }
            closeClientQuietly(engineClient);
            shutdownQuietly(masterNode);
            shutdownQuietly(workerNode);
        }
    }

    /**
     * Guards the worker-loss notification boundary for idle-closed readers: after an idle reader
     * closes and its former worker leaves the cluster, subsequent checkpoints must skip the dead
     * worker without restoring the pipeline, while another live reader on a surviving worker still
     * receives its own closing completion callback and finishes cleanly.
     */
    @Test
    public void testCheckpointAndSecondIdleCloseSucceedAfterClosedReaderWorkerLeaves()
            throws Exception {
        String testCaseName =
                "testCheckpointAndSecondIdleCloseSucceedAfterClosedReaderWorkerLeaves";
        String clusterName = "IdleCloseWorkerLossIT_" + System.currentTimeMillis();
        Path output = Files.createTempDirectory("idle-close-worker-loss-output-");
        Path clusterCheckpointDir = Files.createTempDirectory("idle-close-worker-loss-ckpt-");

        DeployMode previousDeployMode = Common.getDeployMode();

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl worker1 = null;
        HazelcastInstanceImpl worker2 = null;
        HazelcastInstanceImpl worker3 = null;
        SeaTunnelClient engineClient = null;
        Long jobId = null;
        try {
            // Three workers x 2 fixed slots = 6 slots, matching 2 coordinators + 4 readers.
            // With only 2 coordinators across 3 workers, at least one worker hosts only readers.
            int workerSlots = 2;
            SeaTunnelConfig masterConfig =
                    getSeaTunnelConfig(clusterName, clusterCheckpointDir, workerSlots);
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            worker1 =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(clusterName, clusterCheckpointDir, workerSlots));
            worker2 =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(clusterName, clusterCheckpointDir, workerSlots));
            worker3 =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(clusterName, clusterCheckpointDir, workerSlots));

            HazelcastInstanceImpl finalMaster = masterNode;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, finalMaster.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            final SeaTunnelClient finalClient = engineClient;

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientJobProxy job =
                    engineClient
                            .createExecutionContext(
                                    renderJobConf(
                                            testCaseName, "STREAMING", HOLDER_PARALLELISM, output),
                                    jobConfig,
                                    masterConfig)
                            .execute();
            jobId = job.getJobId();
            final long finalJobId = jobId;

            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                Assertions.assertEquals(
                                        HOLDER_PARALLELISM * ROWS_PER_READER,
                                        FileUtils.getFileLineNumberFromDir(output.toString()));
                                Assertions.assertTrue(
                                        latestCheckpointId(finalClient, finalJobId) > 0,
                                        "baseline checkpoint must complete before idle close");
                            });

            JobMaster jobMaster = getJobMaster(finalMaster, finalJobId);
            SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
            Set<Address> coordinatorAddresses =
                    subPlan.getCoordinatorVertexList().stream()
                            .map(PhysicalVertex::getCurrentExecutionAddress)
                            .collect(Collectors.toSet());
            List<HazelcastInstanceImpl> workers = Arrays.asList(worker1, worker2, worker3);
            HazelcastInstanceImpl workerToRetire =
                    workers.stream()
                            .filter(
                                    w ->
                                            !coordinatorAddresses.contains(
                                                    w.getCluster().getLocalMember().getAddress()))
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "Expected a reader-only worker"));
            Address retiredAddress = workerToRetire.getCluster().getLocalMember().getAddress();

            List<PhysicalVertex> allReaders =
                    subPlan.getPhysicalVertexList().stream()
                            .filter(
                                    vertex ->
                                            vertex.getTaskGroup().getTasks().stream()
                                                    .anyMatch(
                                                            SourceSeaTunnelTask.class::isInstance))
                            .collect(Collectors.toList());
            List<PhysicalVertex> readersOnRetiredWorker =
                    allReaders.stream()
                            .filter(v -> retiredAddress.equals(v.getCurrentExecutionAddress()))
                            .collect(Collectors.toList());
            List<PhysicalVertex> survivingReaders =
                    allReaders.stream()
                            .filter(v -> !retiredAddress.equals(v.getCurrentExecutionAddress()))
                            .collect(Collectors.toList());
            Assertions.assertFalse(
                    readersOnRetiredWorker.isEmpty(),
                    "reader-only worker must host at least one reader");
            Assertions.assertTrue(
                    survivingReaders.size() >= 2,
                    "surviving workers must retain at least two live readers");

            // 1. Idle-close every reader hosted on workerToRetire so its slots are fully released.
            for (PhysicalVertex reader : readersOnRetiredWorker) {
                SourceSeaTunnelTask<?, ?> sourceTask =
                        (SourceSeaTunnelTask<?, ?>)
                                reader.getTaskGroup().getTasks().stream()
                                        .filter(SourceSeaTunnelTask.class::isInstance)
                                        .findFirst()
                                        .orElseThrow(
                                                () ->
                                                        new IllegalStateException(
                                                                "Missing source reader task"));
                jobMaster.getCheckpointManager().readyToCloseIdleTask(sourceTask.getTaskLocation());
                Awaitility.await()
                        .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                ExecutionState.FINISHED,
                                                reader.getExecutionState()));
            }
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            0,
                                            assignedSlots(workerToRetire),
                                            "retired worker must have no live slots before"
                                                    + " shutdown"));

            long checkpointBeforeRetire = latestCheckpointId(finalClient, finalJobId);

            // 2. Retire the former worker of the closed idle readers.
            workerToRetire.shutdown();
            if (workerToRetire == worker1) {
                worker1 = null;
            } else if (workerToRetire == worker2) {
                worker2 = null;
            } else {
                worker3 = null;
            }
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalMaster.getCluster().getMembers().size()));
            long workerRetiredAt = System.currentTimeMillis();

            // 3. A later periodic checkpoint must pass without restoring the pipeline, proving the
            //    coordinator skips notifications for the already-closed readers on the dead worker.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                Assertions.assertTrue(
                                        latestCheckpointId(finalClient, finalJobId)
                                                > checkpointBeforeRetire);
                                Assertions.assertTrue(
                                        latestCheckpointTriggerTimestamp(finalClient, finalJobId)
                                                > workerRetiredAt);
                                for (PhysicalVertex closedReader : readersOnRetiredWorker) {
                                    Assertions.assertEquals(
                                            ExecutionState.FINISHED,
                                            closedReader.getExecutionState(),
                                            "pipeline must not restore when the retired worker had"
                                                    + " only idle-closed readers");
                                }
                            });
            long checkpointAfterRetire = latestCheckpointId(finalClient, finalJobId);

            // 4. Close a second live reader on a surviving worker and verify it still receives its
            //    own closing completion callback, finishes, and releases its slot.
            PhysicalVertex secondClosingReader = survivingReaders.get(0);
            Address secondReaderAddress = secondClosingReader.getCurrentExecutionAddress();
            HazelcastInstanceImpl secondReaderWorker =
                    workers.stream()
                            .filter(w -> w != workerToRetire)
                            .filter(
                                    w ->
                                            secondReaderAddress.equals(
                                                    w.getCluster().getLocalMember().getAddress()))
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "Missing surviving worker for second reader"));
            int assignedBeforeSecondClose = assignedSlots(secondReaderWorker);
            SourceSeaTunnelTask<?, ?> secondSourceTask =
                    (SourceSeaTunnelTask<?, ?>)
                            secondClosingReader.getTaskGroup().getTasks().stream()
                                    .filter(SourceSeaTunnelTask.class::isInstance)
                                    .findFirst()
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "Missing second source reader task"));
            jobMaster
                    .getCheckpointManager()
                    .readyToCloseIdleTask(secondSourceTask.getTaskLocation());
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        ExecutionState.FINISHED,
                                        secondClosingReader.getExecutionState(),
                                        "the second idle reader must receive its closing callback"
                                                + " and finish");
                                Assertions.assertEquals(
                                        assignedBeforeSecondClose - 1,
                                        assignedSlots(secondReaderWorker),
                                        "the second idle reader must release its slot");
                                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                Assertions.assertTrue(
                                        latestCheckpointId(finalClient, finalJobId)
                                                > checkpointAfterRetire);
                            });
            long secondCloseCompletedAt = System.currentTimeMillis();

            // 5. A subsequent checkpoint after the second close must also succeed.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                Assertions.assertTrue(
                                        latestCheckpointTriggerTimestamp(finalClient, finalJobId)
                                                > secondCloseCompletedAt);
                            });

            cancelJobBounded(engineClient, finalJobId);
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> Assertions.assertEquals(JobStatus.CANCELED, job.getJobStatus()));
        } finally {
            restoreDeployModeQuietly(previousDeployMode);
            if (jobId != null && engineClient != null) {
                cancelJobQuietly(engineClient, jobId);
            }
            closeClientQuietly(engineClient);
            shutdownQuietly(masterNode);
            shutdownQuietly(worker1);
            shutdownQuietly(worker2);
            shutdownQuietly(worker3);
        }
    }

    /**
     * Renders the shared job template for one of the two jobs of this test.
     *
     * @return path of the rendered job config file
     */
    private static String renderJobConf(
            String jobName, String jobMode, int parallelism, Path outputPath) throws IOException {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_JOB_MODE, jobMode);
        valueMap.put(DYNAMIC_PARALLELISM, String.valueOf(parallelism));
        valueMap.put(DYNAMIC_OUTPUT_PATH, outputPath.toString());
        String targetConfigFilePath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + jobName
                        + "-"
                        + System.nanoTime()
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(
                CONF_TEMPLATE_FILE, valueMap, targetConfigFilePath);
        return targetConfigFilePath;
    }

    private static SeaTunnelConfig getSeaTunnelConfig(
            String clusterName, Path checkpointDir, int slotNum) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(TestUtils.getClusterName(clusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots make the cluster capacity a hard ceiling, which is what forces the WAIT
        // strategy to queue the waiter instead of overcommitting the worker.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(slotNum);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        // Keep every checkpoint of this short test so retention cleanup cannot race the assertions.
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .getStoragePluginConfig()
                .put("namespace", checkpointDir.toString());
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .setMaxRetainedCheckpoints(50);
        return seaTunnelConfig;
    }

    /** Number of slots the worker currently has assigned to task groups. */
    private static int assignedSlots(HazelcastInstanceImpl workerNode) {
        SeaTunnelServer workerServer =
                workerNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return workerServer.getSlotService().getWorkerProfile().getAssignedSlots().length;
    }

    /** Number of jobs the master's pending-job scheduler currently holds queued. */
    private static int pendingJobCount(HazelcastInstanceImpl masterNode) {
        SeaTunnelServer server =
                masterNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        Assertions.assertNotNull(
                server.getCoordinatorService(), "The coordinator service is not active yet");
        return server.getCoordinatorService().getPendingJobCount();
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server =
                masterNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService().getJobMaster(jobId);
    }

    /**
     * Returns the checkpoint id of the latest restore-eligible checkpoint of the job's single
     * pipeline, or {@code 0} while none is visible yet. Returning {@code 0} instead of throwing
     * keeps this helper usable inside an Awaitility block.
     */
    private static long latestCheckpointId(SeaTunnelClient client, long jobId) {
        try {
            List<JobPipelineCheckpointData> checkpoints =
                    client.getJobClient().getCheckpointData(jobId, RestoreMode.CHECKPOINT);
            return checkpoints == null || checkpoints.isEmpty()
                    ? 0L
                    : checkpoints.get(0).getCheckpointId();
        } catch (Exception e) {
            log.warn("Checkpoint data of job {} is not readable yet: {}", jobId, e.getMessage());
            return 0L;
        }
    }

    /**
     * Returns the trigger timestamp of the latest restore-eligible checkpoint of the job's single
     * pipeline, or {@code 0} while none is visible yet, so a progress assertion can compare it
     * against the wall-clock moment an event completed.
     */
    private static long latestCheckpointTriggerTimestamp(SeaTunnelClient client, long jobId) {
        try {
            List<JobPipelineCheckpointData> checkpoints =
                    client.getJobClient().getCheckpointData(jobId, RestoreMode.CHECKPOINT);
            return checkpoints == null || checkpoints.isEmpty()
                    ? 0L
                    : checkpoints.get(0).getTriggerTimestamp();
        } catch (Exception e) {
            log.warn("Checkpoint data of job {} is not readable yet: {}", jobId, e.getMessage());
            return 0L;
        }
    }

    /**
     * Cancels the job and waits at most {@link #CLEANUP_CANCEL_TIMEOUT_SECONDS}.
     *
     * <p>{@code ClientJobProxy#cancelJob()} joins the coordinator response without any
     * test-controlled timeout. Running it on a daemon thread keeps a stuck response from blocking
     * the terminal assertion and the teardown.
     */
    private static void cancelJobBounded(SeaTunnelClient client, long jobId) throws Exception {
        Thread cancelThread =
                new Thread(
                        () -> client.getJobClient().cancelJob(jobId),
                        "idle-close-admission-cancel");
        cancelThread.setDaemon(true);
        cancelThread.start();
        cancelThread.join(TimeUnit.SECONDS.toMillis(CLEANUP_CANCEL_TIMEOUT_SECONDS));
        if (cancelThread.isAlive()) {
            Assertions.fail("Cancelling job " + jobId + " did not finish within the bound");
        }
    }

    /** Cancels the job with a bounded wait, so a stuck cancellation cannot block the teardown. */
    private static void cancelJobQuietly(SeaTunnelClient client, long jobId) {
        try {
            cancelJobBounded(client, jobId);
        } catch (Throwable t) {
            log.warn("Failed to cancel job {} during teardown: {}", jobId, t.getMessage());
        }
    }

    private static void closeClientQuietly(SeaTunnelClient client) {
        if (client == null) {
            return;
        }
        try {
            client.close();
        } catch (Throwable t) {
            log.warn("Failed to close the engine client during teardown: {}", t.getMessage());
        }
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            node.shutdown();
        } catch (Throwable t) {
            log.warn("Failed to shut down a cluster member during teardown: {}", t.getMessage());
        }
    }

    private static void restoreDeployModeQuietly(DeployMode previousDeployMode) {
        try {
            Common.setDeployMode(previousDeployMode);
        } catch (Throwable t) {
            log.warn("Failed to restore the deploy mode during teardown: {}", t.getMessage());
        }
    }
}
