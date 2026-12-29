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

package org.apache.seatunnel.engine.e2e.committerrestore;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the restore point shared by a sink writer and its aggregated committer.
 *
 * <p>A sink that owns a {@link org.apache.seatunnel.api.sink.SinkAggregatedCommitter} keeps two
 * pieces of checkpoint state that only make sense together: the writer state (what the writer has
 * accepted, so it can continue without dropping or duplicating rows) and the aggregated committer
 * state (the commit info of the checkpoint, so the committer can re-commit exactly the batch the
 * restored writer will produce). {@code SubPlan#stateProcess} restores a failed pipeline in place
 * from {@code latestCompletedCheckpoint}, and {@code CheckpointCoordinator#restoreTaskState}
 * rebuilds every task's state from that single checkpoint. The contract this test pins is that both
 * pieces really come from the <em>same</em> completed checkpoint: the restored writer must receive
 * the writer state of checkpoint {@code X}, the restored aggregated committer must receive the
 * commit info of that same {@code X}, and {@code X} must be a checkpoint that had already completed
 * before the failure, never the checkpoint that was in flight when the attempt died.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The writer state and the committer
 * state travel through different task groups, different action-state keys and different restore
 * entry points ({@code SinkFlowLifeCycle#restoreState} versus {@code
 * SinkAggregatedCommitterTask#restoreState}). A restore that hands the writer a newer checkpoint
 * than the committer (or vice versa) makes the pipeline re-emit rows the committer has already
 * committed, or commits a batch the writer will never produce, which is a silent exactly-once
 * violation rather than a visible failure. A restore that drops the committer state entirely looks
 * healthy in logs: the pipeline reaches {@code RUNNING}, but the commit bookkeeping of the last
 * checkpoint is gone. Neither symptom is observable without a real cluster and real checkpoint
 * files.
 *
 * <p><b>Why the existing coverage does not reach it.</b> The existing engine checkpoint tests
 * assert job-level restore outcomes ({@code SavepointRestoreIT}, {@code JobRestoreIT}, {@code
 * CheckpointRestoreWithStopIT}) or pipeline-level restore counters ({@code
 * ClusterFaultToleranceTwoPipelineIT}), and the connector E2E suites assert sink data only after a
 * successful commit, not the restore <em>point</em> the committer was handed. Engine-side unit
 * tests drive {@code SinkAggregatedCommitterTask} with mocks, so they cannot show what a real
 * pipeline restore actually delivers to a re-created committer.
 *
 * <p><b>Determinism.</b> The engine cluster runs inside the test JVM, so {@link
 * CommitterStateProbeRecords} publishes what the restored writer and the restored committer
 * received directly from the code under test. The test arms the failure only after the committer
 * has committed two checkpoints, and it arms it against a completion boundary it owns: the next
 * completion notification is parked inside the aggregated committer, so the checkpoint completed
 * before the failure by construction and no newer checkpoint can become the latest completed one
 * while the failure is injected. The injected failure fires once from {@code write()}, and every
 * observation is a wait on a real state change instead of a sleep. The writer applies 1 ms of
 * backpressure per row and {@code FakeSource} keeps producing, so rows are still flowing when the
 * restored attempt starts and progress after restore is observable too.
 */
@Slf4j
public class CommitterStateRestoreIT {

    private static final String CONF_FILE =
            "committer-restore/stream_fake_to_committer_state_probe_sink.conf";
    private static final String JOB_NAME = "CommitterStateRestoreIT";

    /**
     * Fixed pool of the single hybrid node: enumerator + writer group + committer group + spare.
     */
    private static final int SLOT_NUM = 4;

    /** Checkpoints the committer must have committed before the test injects the failure. */
    private static final int CHECKPOINTS_BEFORE_FAILURE = 2;

    private static final long STATE_TIMEOUT_SECONDS = 180;

    private static final long RESTORE_OBSERVATION_TIMEOUT_SECONDS = 120;

    private static final long POST_RESTORE_PROGRESS_TIMEOUT_SECONDS = 120;

    private static final long CANCEL_TIMEOUT_SECONDS = 60;

    @Test
    public void testRestoreUsesOneCheckpointForWriterAndAggregatedCommitter() throws Exception {
        String testClusterName = "CommitterStateRestoreIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig clusterConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        clusterConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        clusterConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        clusterConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        clusterConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        clusterConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));

        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            SeaTunnelServer seaTunnelServer =
                    node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

            awaitPoolSlicesUnassigned(seaTunnelServer, SLOT_NUM);
            SlotPoolSnapshot baseline = SlotPoolSnapshot.of(seaTunnelServer);

            Common.setDeployMode(DeployMode.CLIENT);
            String confPath = TestUtils.getResource(CONF_FILE);

            engineClient = new SeaTunnelClient(clientConfig);

            CommitterStateProbeRecords.reset();
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME);
            ClientJobProxy job =
                    engineClient
                            .createExecutionContext(confPath, jobConfig, clusterConfig)
                            .execute();
            long jobId = job.getJobId();
            log.info("Submitted job {}", jobId);

            awaitJobStatus(job, JobStatus.RUNNING);

            // A checkpoint is only usable as a restore point after the committer has committed it,
            // so the injection waits for two committed checkpoints instead of a fixed delay. The
            // last of them must already carry rows, otherwise the writer state at the restore point
            // would be empty and the "state was restored" evidence would be indistinguishable from
            // a fresh writer.
            awaitCondition(
                    () -> {
                        List<CommitterStateProbeRecords.CommitRecord> commits =
                                CommitterStateProbeRecords.commits();
                        return commits.size() >= CHECKPOINTS_BEFORE_FAILURE
                                && commits.get(commits.size() - 1).getRows() > 0;
                    },
                    STATE_TIMEOUT_SECONDS,
                    "committer to commit "
                            + CHECKPOINTS_BEFORE_FAILURE
                            + " checkpoints with rows at the last one");
            Long lastCommittedBeforeArming = CommitterStateProbeRecords.lastCommittedCheckpointId();
            log.info(
                    "Job {} is RUNNING and the committer committed checkpoints {}",
                    jobId,
                    CommitterStateProbeRecords.committedCheckpointIds());

            // Linearize the injected failure against a completion boundary the test owns: the next
            // completion notification parks inside the aggregated committer, so no checkpoint above
            // it can become the latest completed checkpoint while the failure is armed. A commit
            // timestamp is only a downstream event of the completion decision, so it cannot be used
            // to prove that the selected checkpoint completed before the failure.
            CommitterStateProbeRecords.holdNextCommit();
            long completedBeforeFailure;
            try {
                completedBeforeFailure =
                        CommitterStateProbeRecords.awaitHeldCommit(STATE_TIMEOUT_SECONDS);
            } catch (RuntimeException | InterruptedException e) {
                CommitterStateProbeRecords.releaseCommitHold();
                throw e;
            }
            log.info(
                    "Job {} parked the completion notification of checkpoint {}",
                    jobId,
                    completedBeforeFailure);

            // The writer fails the next row it accepts, i.e. after a checkpoint that is known to
            // have completed: its completion notification is parked right now.
            CommitterStateProbeRecords.arm();

            Set<JobStatus> observedStatuses =
                    awaitRestoreWhileJobStaysRunning(job, RESTORE_OBSERVATION_TIMEOUT_SECONDS);
            Assertions.assertTrue(
                    CommitterStateProbeRecords.hasFailed(),
                    "The injected failure never fired, the restore window was not entered");
            Set<JobStatus> expectedStatuses = new LinkedHashSet<>();
            expectedStatuses.add(JobStatus.RUNNING);
            Assertions.assertEquals(
                    expectedStatuses,
                    observedStatuses,
                    "A pipeline restore must not move the job out of RUNNING");

            List<CommitterStateProbeRecords.WriterRestoreRecord> writerRestores =
                    CommitterStateProbeRecords.writerRestores();
            Assertions.assertEquals(
                    1,
                    writerRestores.size(),
                    "The pipeline must be restored exactly once, writer restores: "
                            + writerRestores);
            long restoredCheckpointId = writerRestores.get(0).getCheckpointId();
            long restoredRows = writerRestores.get(0).getRestoredRows();
            Assertions.assertTrue(
                    restoredRows > 0,
                    "The restored writer must receive a non-empty writer state, got: "
                            + writerRestores.get(0));
            Assertions.assertTrue(
                    lastCommittedBeforeArming != null
                            && restoredCheckpointId >= lastCommittedBeforeArming,
                    "The restore point must be the latest completed checkpoint ("
                            + lastCommittedBeforeArming
                            + "), got "
                            + restoredCheckpointId);
            log.info(
                    "Writer restored from checkpoint {} with {} rows",
                    restoredCheckpointId,
                    restoredRows);
            Assertions.assertEquals(
                    commitRecord(restoredCheckpointId).getRows(),
                    restoredRows,
                    "The restored writer state must be the one snapshotted at checkpoint "
                            + restoredCheckpointId);

            assertCommitterRestoredFrom(
                    restoredCheckpointId, CommitterStateProbeRecords.committerRestores());
            Assertions.assertTrue(
                    restoredCheckpointId >= completedBeforeFailure,
                    "The restore point ("
                            + restoredCheckpointId
                            + ") must not be older than the checkpoint whose completion the test"
                            + " observed before injecting the failure ("
                            + completedBeforeFailure
                            + ")");

            JobMaster jobMaster = seaTunnelServer.getCoordinatorService().getJobMaster(jobId);
            Assertions.assertNotNull(jobMaster, "The restored job must still have a job master");
            Assertions.assertEquals(
                    1,
                    jobMaster.getPhysicalPlan().getPipelineList().get(0).getPipelineRestoreNum(),
                    "A cancel-free failure must restore the pipeline in place exactly once");

            // The restored attempt must keep running: rows flow and the next checkpoint completes
            // above the restore point, which proves checkpointing continued instead of wedging.
            long rowsAtRestore = CommitterStateProbeRecords.writtenRows();
            awaitCondition(
                    () -> CommitterStateProbeRecords.writtenRows() > rowsAtRestore + 100,
                    POST_RESTORE_PROGRESS_TIMEOUT_SECONDS,
                    "the restored writer to keep accepting rows");
            awaitCondition(
                    () ->
                            CommitterStateProbeRecords.committedCheckpointIds().stream()
                                    .anyMatch(id -> id > restoredCheckpointId),
                    POST_RESTORE_PROGRESS_TIMEOUT_SECONDS,
                    "a checkpoint above " + restoredCheckpointId + " to be committed");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "The job must stay RUNNING while the restored pipeline keeps checkpointing");

            job.cancelJob();
            awaitJobStatus(job, JobStatus.CANCELED);

            SlotPoolSnapshot afterCancel = awaitPoolRestored(seaTunnelServer, baseline);
            log.info("Pool restored after cancellation: {}", afterCancel);

            IMap<PipelineLocation, ?> ownedSlotProfiles =
                    node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            Set<Long> ownedJobIds =
                    ownedSlotProfiles.keySet().stream()
                            .map(PipelineLocation::getJobId)
                            .collect(Collectors.toCollection(TreeSet::new));
            Assertions.assertFalse(
                    ownedJobIds.contains(jobId),
                    "A cancelled job must not keep any slot ownership record, owned job ids: "
                            + ownedJobIds);
            awaitCondition(
                    () -> seaTunnelServer.getCoordinatorService().getJobMaster(jobId) == null,
                    CANCEL_TIMEOUT_SECONDS,
                    "the cancelled job master to be released");
        } finally {
            CommitterStateProbeRecords.releaseCommitHold();
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                try {
                    if (node != null) {
                        node.shutdown();
                    }
                } finally {
                    CommitterStateProbeRecords.reset();
                }
            }
        }
    }

    /**
     * The restored aggregated committer must have been handed the aggregated commit info of the
     * same checkpoint the writer was restored from.
     */
    private static void assertCommitterRestoredFrom(
            long restoredCheckpointId,
            List<CommitterStateProbeRecords.CommitterRestoreRecord> committerRestores) {
        long failureTimestampNanos = CommitterStateProbeRecords.failureTimestampNanos();
        List<CommitterStateProbeRecords.CommitterRestoreRecord> restoreInvocations =
                committerRestores.stream()
                        .filter(
                                record ->
                                        failureTimestampNanos > 0
                                                && record.getTimestampNanos()
                                                        > failureTimestampNanos)
                        .collect(Collectors.toList());
        Assertions.assertEquals(
                1,
                restoreInvocations.size(),
                "The in-place restore must hand the aggregated committer its state exactly once,"
                        + " restore invocations: "
                        + committerRestores);
        List<Long> restoredCommitterCheckpointIds = restoreInvocations.get(0).getCheckpointIds();
        Assertions.assertFalse(
                restoredCommitterCheckpointIds.isEmpty(),
                "The in-place restore handed the aggregated committer no commit state");
        for (Long id : restoredCommitterCheckpointIds) {
            Assertions.assertEquals(
                    restoredCheckpointId,
                    id,
                    "Writer and aggregated committer must be restored from the same checkpoint,"
                            + " writer checkpoint: "
                            + restoredCheckpointId
                            + ", committer checkpoints: "
                            + restoredCommitterCheckpointIds);
        }
    }

    private static CommitterStateProbeRecords.CommitRecord commitRecord(long checkpointId) {
        CommitterStateProbeRecords.CommitRecord commit =
                CommitterStateProbeRecords.commits().stream()
                        .filter(record -> record.getCheckpointId() == checkpointId)
                        .findFirst()
                        .orElse(null);
        Assertions.assertNotNull(
                commit,
                "Checkpoint "
                        + checkpointId
                        + " was never committed, committed checkpoints: "
                        + CommitterStateProbeRecords.committedCheckpointIds());
        return commit;
    }

    /**
     * Waits for the in-place restore while continuously sampling the job status.
     *
     * <p>Checking the status in a loop instead of sampling it once after the fact is what makes the
     * "restore never leaves RUNNING" part of the contract meaningful.
     */
    private static Set<JobStatus> awaitRestoreWhileJobStaysRunning(
            ClientJobProxy job, long timeoutSeconds) throws InterruptedException {
        Set<JobStatus> observed = new LinkedHashSet<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < deadline) {
            observed.add(job.getJobStatus());
            boolean committerRestoredAfterFailure =
                    CommitterStateProbeRecords.committerRestores().stream()
                            .anyMatch(
                                    record ->
                                            CommitterStateProbeRecords.hasFailed()
                                                    && record.getTimestampNanos()
                                                            > CommitterStateProbeRecords
                                                                    .failureTimestampNanos());
            if (CommitterStateProbeRecords.hasFailed()) {
                // The failure is recorded, so release the parked completion notification and let
                // the in-place restore proceed. Nothing above the held checkpoint can have
                // completed before this point: its completion notification is still parked.
                CommitterStateProbeRecords.releaseCommitHold();
            }
            if (!CommitterStateProbeRecords.writerRestores().isEmpty()
                    && committerRestoredAfterFailure) {
                return observed;
            }
            Thread.sleep(50L);
        }
        Assertions.fail(
                "The pipeline was not restored within "
                        + timeoutSeconds
                        + "s; writer restores: "
                        + CommitterStateProbeRecords.writerRestores()
                        + ", committer restores: "
                        + CommitterStateProbeRecords.committerRestores()
                        + ", job statuses observed: "
                        + observed);
        return observed;
    }

    private static void awaitCondition(
            BooleanSupplier condition, long timeoutSeconds, String description) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> Assertions.assertTrue(condition.getAsBoolean(), description));
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "Unexpected job status for job " + jobProxy.getJobId()));
    }

    private static void awaitPoolSlicesUnassigned(SeaTunnelServer seaTunnelServer, int slotNum) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        slotNum, unassignedSlotIds(seaTunnelServer).size()));
    }

    private static SlotPoolSnapshot awaitPoolRestored(
            SeaTunnelServer seaTunnelServer, SlotPoolSnapshot baseline) {
        Awaitility.await()
                .atMost(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        baseline,
                                        SlotPoolSnapshot.of(seaTunnelServer),
                                        "The fixed-slot pool must return to its pre-job state"));
        return SlotPoolSnapshot.of(seaTunnelServer);
    }

    private static Set<Integer> unassignedSlotIds(SeaTunnelServer seaTunnelServer) {
        WorkerProfile workerProfile = seaTunnelServer.getSlotService().getWorkerProfile();
        SlotProfile[] unassignedSlots = workerProfile.getUnassignedSlots();
        if (unassignedSlots == null) {
            return new TreeSet<>();
        }
        return Arrays.stream(unassignedSlots)
                .map(SlotProfile::getSlotID)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    /** Immutable view of the worker's fixed-slot pool: which slices are free and how much heap. */
    private static final class SlotPoolSnapshot {
        private final Set<Integer> unassignedSlotIds;
        private final int assignedSlotCount;
        private final long unassignedHeapBytes;

        private SlotPoolSnapshot(
                Set<Integer> unassignedSlotIds, int assignedSlotCount, long unassignedHeapBytes) {
            this.unassignedSlotIds = unassignedSlotIds;
            this.assignedSlotCount = assignedSlotCount;
            this.unassignedHeapBytes = unassignedHeapBytes;
        }

        static SlotPoolSnapshot of(SeaTunnelServer seaTunnelServer) {
            WorkerProfile workerProfile = seaTunnelServer.getSlotService().getWorkerProfile();
            SlotProfile[] assignedSlots = workerProfile.getAssignedSlots();
            SlotProfile[] unassignedSlots = workerProfile.getUnassignedSlots();
            return new SlotPoolSnapshot(
                    unassignedSlotIds(seaTunnelServer),
                    assignedSlots == null ? 0 : assignedSlots.length,
                    workerProfile.getUnassignedResource().getHeapMemory().getBytes());
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SlotPoolSnapshot)) {
                return false;
            }
            SlotPoolSnapshot other = (SlotPoolSnapshot) o;
            return assignedSlotCount == other.assignedSlotCount
                    && unassignedHeapBytes == other.unassignedHeapBytes
                    && unassignedSlotIds.equals(other.unassignedSlotIds);
        }

        @Override
        public int hashCode() {
            return Objects.hash(unassignedSlotIds, assignedSlotCount, unassignedHeapBytes);
        }

        @Override
        public String toString() {
            return "unassignedSlotIds="
                    + unassignedSlotIds
                    + ", assignedSlotCount="
                    + assignedSlotCount
                    + ", unassignedHeapBytes="
                    + unassignedHeapBytes;
        }
    }
}
