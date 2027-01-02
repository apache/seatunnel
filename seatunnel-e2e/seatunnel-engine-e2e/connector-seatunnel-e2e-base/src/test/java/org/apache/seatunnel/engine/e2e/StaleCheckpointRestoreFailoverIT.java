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
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.stalecheckpoint.StaleCheckpointFailingSinkWriter;
import org.apache.seatunnel.engine.e2e.stalecheckpoint.StaleCheckpointStorageProbe;
import org.apache.seatunnel.engine.e2e.stalecheckpoint.StaleCheckpointStorageProbe.StoreEvent;
import org.apache.seatunnel.engine.e2e.stalecheckpoint.StaleCheckpointStorageProbe.TakeoverRead;
import org.apache.seatunnel.engine.e2e.stalecheckpoint.StaleCheckpointTrackingStorage;
import org.apache.seatunnel.engine.e2e.stalecheckpoint.StaleCheckpointTrackingStorageFactory;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.apache.commons.io.FileUtils;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * End-to-end regression coverage for the recovery point a master failover selects after the same
 * savepoint has been restored more than once.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> A savepoint restore keeps the source
 * job id, so the restored run writes periodic checkpoints into the same {@code <job-id>} directory
 * as the savepoint, and the checkpoint-id counter continues from {@code savepoint id + 1}. If that
 * restored run fails, its checkpoints stay on disk, and restoring the same savepoint again starts a
 * <em>new</em> attempt whose checkpoint ids overlap the superseded attempt's ids but are written
 * later. The durable store therefore contains several different states under one checkpoint id of
 * one job id: the current attempt's states, written most recently, and the superseded attempt's
 * states, written earlier.
 *
 * <p>The recovery point used after a master failover must be the current attempt's newest durable
 * state. Checkpoint ids are per attempt and are rewound by a restore, so the highest id is not the
 * newest recovery point; {@code CheckpointStorage#getLatestCheckpointByJobIdAndPipelineId} resolves
 * the latest durable checkpoint by the write order encoded in the stored checkpoint file name, not
 * by the checkpoint id. A change that "simplifies" that lookup to compare checkpoint ids, or a
 * restore path that forgets to supersede the old attempt, still leaves the job RUNNING and
 * checkpointing, but resumes it from a state that belongs to a different execution: the records
 * consumed by the second attempt are replayed or skipped while exactly-once output silently breaks.
 *
 * <p><b>How the contract is asserted.</b> One streaming FakeSource pipeline runs on a two-master
 * plus one-worker in-JVM cluster. The test stops it with a savepoint, restores the same job id,
 * lets that attempt complete checkpoints and then arms the test sink so the attempt fails with
 * {@code job.retry.times = 0} (leaving its higher-id checkpoints on disk). It then restores the
 * same savepoint again and kills the active master. The recovering master's own checkpoint
 * selection is observed, and its selected state must be the current attempt's newest durable state,
 * byte for byte, so the recovered coordinator must continue from that checkpoint id plus one. A
 * recovery point chosen by highest id, or one taken from the superseded attempt's state that
 * carries the very same checkpoint id, is rejected.
 *
 * <p><b>Why ids alone are not the oracle.</b> Both attempts write under the same job id and reuse
 * the same checkpoint ids, so a numeric interval cannot distinguish "the current attempt's newest
 * state" from "a superseded state with an equal or higher id". {@link StaleCheckpointStorageProbe}
 * therefore records, for every durable write, the attempt epoch that produced it and the
 * fingerprint of the exact serialized {@code PipelineState}, and separately records the state the
 * real delegate returns to the recovering master. The expected write is fixed by holding the
 * current attempt's write at its publication boundary before the master is killed, so the
 * comparison is not a race with the 2000 ms checkpoint interval. Controls drive the same oracle
 * with the superseded attempt's stored copies (equal id and stale intermediate id) and with its
 * highest id, and all of them must be rejected; the maximum-id negative control on the first
 * recovered id is kept.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SavepointRestoreMasterFailoverIT}
 * (PR #13460) covers a savepoint-restored job whose own checkpoints are the only ones on disk;
 * {@code SavepointRestoreIT} and {@code SavepointClusterRestartRestoreIT} never fail a restored
 * attempt and restore again; {@code CheckpointCoordinatorFailoverIT} and {@code
 * ClusterFaultToleranceIT} never restore from a savepoint at all. No existing test creates two
 * attempts from the same savepoint whose stored checkpoint ids overlap in opposite write order.
 */
@Slf4j
public class StaleCheckpointRestoreFailoverIT {

    private static final String CONF_FILE =
            "stale-checkpoint/stream_fake_to_stale_checkpoint_sink.conf";

    private static final String JOB_NAME = "StaleCheckpointRestoreFailoverIT";

    /** The fixture produces exactly one pipeline. */
    private static final int PIPELINE_ID = 1;

    /**
     * Number of periodic checkpoints the superseded restore attempt must complete before it is
     * failed. This opens a gap between the ids that attempt and the next one allocate, so the
     * current attempt can complete at least one checkpoint while still staying below the superseded
     * attempt's highest id.
     */
    private static final int SUPERSEDED_ATTEMPT_CHECKPOINTS = 4;

    /**
     * The current attempt must stay at least this far below the superseded attempt's highest id.
     */
    private static final long REQUIRED_ID_GAP = 2;

    private static final long STATE_TIMEOUT_SECONDS = 180;

    private static final long CLUSTER_TIMEOUT_SECONDS = 30;

    @Test
    public void testFailoverResumesCurrentAttemptNotSupersededRestore() throws Exception {
        String clusterName = "StaleCheckpointRestoreFailoverIT_" + System.currentTimeMillis();
        Path namespace = Files.createTempDirectory("zeta-stale-checkpoint-");
        StaleCheckpointStorageProbe.reset();
        StaleCheckpointFailingSinkWriter.reset();

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        try {
            SeaTunnelConfig masterNode1Config = newClusterConfig(clusterName, namespace);
            SeaTunnelConfig masterNode2Config = newClusterConfig(clusterName, namespace);
            SeaTunnelConfig workerNodeConfig = newClusterConfig(clusterName, namespace);

            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);
            awaitClusterSize(masterNode1, 3);

            SeaTunnelServer server =
                    masterNode1.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertTrue(
                    server.getCheckpointService().getCheckpointStorage()
                            instanceof StaleCheckpointTrackingStorage,
                    "the checkpoint-write probe storage plugin must be active, but got "
                            + server.getCheckpointService().getCheckpointStorage().getClass());

            Common.setDeployMode(DeployMode.CLIENT);
            String confPath = TestUtils.getResource(CONF_FILE);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            ClientJobProxy job =
                    engineClient
                            .createExecutionContext(confPath, jobConfig, masterNode1Config)
                            .execute();
            long jobId = job.getJobId();
            awaitJobStatus(job, JobStatus.RUNNING);

            // A running checkpoint pipeline is the precondition for a savepoint that is not the
            // job's first checkpoint.
            long periodicBeforeSavepoint =
                    awaitCheckpointAbove(jobClient, jobId, RestoreMode.CHECKPOINT, 0L, "periodic")
                            .getCheckpointId();
            awaitSavepoint(engineClient, jobId);
            awaitJobStatus(job, JobStatus.SAVEPOINT_DONE);
            long savepointId =
                    awaitCheckpointAbove(
                                    jobClient,
                                    jobId,
                                    RestoreMode.SAVEPOINT,
                                    periodicBeforeSavepoint,
                                    "savepoint")
                            .getCheckpointId();
            log.info("Job {} produced savepoint {} for the restore contract", jobId, savepointId);

            // ---- Attempt 1: restore the savepoint, checkpoint above it, then fail the attempt.
            // The probe tags every following store with this epoch, so the states of this attempt
            // stay identifiable after the current attempt has stored its own states.
            long supersededAttempt = StaleCheckpointStorageProbe.beginAttempt();
            ClientJobProxy attempt1 =
                    engineClient
                            .restoreExecutionContext(confPath, jobConfig, masterNode1Config, jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId, attempt1.getJobId(), "A savepoint restore must keep the job id");
            awaitJobStatus(attempt1, JobStatus.RUNNING);

            long awaitedId = savepointId + SUPERSEDED_ATTEMPT_CHECKPOINTS;
            awaitStoredCheckpointAbove(supersededAttempt, awaitedId, "superseded restore attempt");

            StaleCheckpointFailingSinkWriter.arm();
            awaitJobStatus(attempt1, JobStatus.FAILED);

            long supersededAttemptHighestId = highestStoredIdOfAttempt(supersededAttempt);
            Assertions.assertTrue(
                    supersededAttemptHighestId >= awaitedId,
                    "The superseded restore attempt must leave checkpoints above the savepoint on"
                            + " disk, but the highest stored id is "
                            + supersededAttemptHighestId
                            + " (savepoint "
                            + savepointId
                            + "). Recorded events: "
                            + StaleCheckpointStorageProbe.describe());
            StoreEvent supersededAttemptHighestWrite =
                    requireStoreEvent(
                            supersededAttempt,
                            supersededAttemptHighestId,
                            "superseded restore attempt");

            // The failed attempt's checkpoints are the body of the contract: they must still be
            // stored when the same savepoint is restored again.
            Assertions.assertTrue(
                    Files.isRegularFile(Path.of(supersededAttemptHighestWrite.getLocation())),
                    "The failed restore attempt's checkpoint "
                            + supersededAttemptHighestId
                            + " must stay stored at "
                            + supersededAttemptHighestWrite.getLocation()
                            + ". Recorded events: "
                            + StaleCheckpointStorageProbe.describe());

            // The next attempt must be able to complete checkpoints again.
            StaleCheckpointFailingSinkWriter.reset();

            // ---- Attempt 2: restore the SAME savepoint while the superseded attempt's
            // higher-id checkpoints are still on disk.
            long currentAttempt = StaleCheckpointStorageProbe.beginAttempt();
            // Hold the current attempt's first write at its publication boundary. The engine
            // completes checkpoints sequentially under the coordinator lock, so while a write is
            // held no later state can be published: each expected write below is the current
            // attempt's newest durable state at that moment, not a snapshot racing the 2000 ms
            // checkpoint interval.
            StaleCheckpointStorageProbe.holdNextStoreOfAttempt(currentAttempt);
            ClientJobProxy attempt2 =
                    engineClient
                            .restoreExecutionContext(confPath, jobConfig, masterNode1Config, jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId, attempt2.getJobId(), "A savepoint restore must keep the job id");
            awaitJobStatus(attempt2, JobStatus.RUNNING);

            StoreEvent firstCurrentAttemptWrite =
                    awaitHeldStore("current restore attempt's first checkpoint");
            StaleCheckpointStorageProbe.releaseHeldStore();

            // The failover must resume from the newest state of the current attempt, so let the
            // attempt publish one more checkpoint and hold that one: the selected state then has to
            // be this write, not the attempt's previous write and not any higher-id state of the
            // superseded attempt.
            StaleCheckpointStorageProbe.holdNextStoreOfAttempt(currentAttempt);
            StoreEvent expectedCurrentWrite =
                    awaitHeldStore("current restore attempt's newest checkpoint");
            long currentAttemptHighestId = expectedCurrentWrite.getCheckpointId();
            Assertions.assertTrue(
                    currentAttemptHighestId > firstCurrentAttemptWrite.getCheckpointId(),
                    "Test setup: the held write must be a later checkpoint than the current"
                            + " attempt's first one ("
                            + firstCurrentAttemptWrite.getCheckpointId()
                            + "), but it is "
                            + currentAttemptHighestId
                            + ". Recorded events: "
                            + StaleCheckpointStorageProbe.describe());
            Assertions.assertTrue(
                    supersededAttemptHighestId - currentAttemptHighestId >= REQUIRED_ID_GAP,
                    "Test setup: the current attempt must stay below the superseded attempt's"
                            + " higher ids before the failover, otherwise a checkpoint-id based"
                            + " recovery point is indistinguishable. Current attempt highest id "
                            + currentAttemptHighestId
                            + ", superseded attempt highest id "
                            + supersededAttemptHighestId);

            // Controls. The superseded attempt stored states under the very same checkpoint id and
            // under the ids between the current attempt's and its own highest id. Selecting any of
            // them is the defect under test, so the oracle has to reject them; the positive control
            // shows it accepts the expected write.
            StoreEvent supersededSameIdWrite =
                    requireStoreEvent(
                            supersededAttempt,
                            currentAttemptHighestId,
                            "superseded restore attempt");
            StoreEvent supersededIntermediateWrite =
                    requireStoreEvent(
                            supersededAttempt,
                            currentAttemptHighestId + 1,
                            "superseded restore attempt");
            Assertions.assertNotEquals(
                    supersededSameIdWrite.getStateFingerprint(),
                    expectedCurrentWrite.getStateFingerprint(),
                    "Two attempts that stored checkpoint "
                            + currentAttemptHighestId
                            + " must have stored distinguishable state bytes, otherwise a state"
                            + " fingerprint cannot establish which lineage was selected. Recorded"
                            + " events: "
                            + StaleCheckpointStorageProbe.describe());
            Assertions.assertNotEquals(
                    supersededSameIdWrite.getLocation(),
                    expectedCurrentWrite.getLocation(),
                    "Two attempts that stored checkpoint "
                            + currentAttemptHighestId
                            + " must have written different checkpoint files. Recorded events: "
                            + StaleCheckpointStorageProbe.describe());
            Assertions.assertTrue(
                    Files.isRegularFile(Path.of(supersededSameIdWrite.getLocation())),
                    "The superseded attempt's checkpoint "
                            + currentAttemptHighestId
                            + " must still be stored at "
                            + supersededSameIdWrite.getLocation()
                            + " when the failover selects a recovery point. Recorded events: "
                            + StaleCheckpointStorageProbe.describe());
            Assertions.assertTrue(
                    selectsCurrentAttemptWrite(
                            expectedCurrentWrite.getCheckpointId(),
                            expectedCurrentWrite.getStateFingerprint(),
                            expectedCurrentWrite),
                    "The lineage oracle must accept the current attempt's newest durable write");
            assertSelectionRejected(
                    supersededSameIdWrite,
                    expectedCurrentWrite,
                    "the superseded attempt's state stored under the same checkpoint id");
            assertSelectionRejected(
                    supersededIntermediateWrite,
                    expectedCurrentWrite,
                    "the superseded attempt's stale intermediate state");
            assertSelectionRejected(
                    supersededAttemptHighestWrite,
                    expectedCurrentWrite,
                    "the superseded attempt's highest-id state");

            // Give the two current checkpoints the same filename timestamp while writes are
            // paused. The job-wide query and the recovering master must both pick the higher ID.
            Path latest = Path.of(expectedCurrentWrite.getLocation());
            String timestamp = latest.getFileName().toString().split("-")[0];
            Files.move(
                    Path.of(firstCurrentAttemptWrite.getLocation()),
                    latest.resolveSibling(
                            timestamp
                                    + "-999-"
                                    + PIPELINE_ID
                                    + "-"
                                    + firstCurrentAttemptWrite.getCheckpointId()
                                    + ".ser"));
            Assertions.assertEquals(
                    currentAttemptHighestId,
                    jobClient.getCheckpointData(jobId, RestoreMode.NONE).get(0).getCheckpointId());

            // ---- Kill the active master. The new master must resume from the current attempt's
            // newest checkpoint, not from the superseded attempt's higher ids.
            long sequenceBeforeShutdown = StaleCheckpointStorageProbe.sequenceCursor();
            long failoverStart = System.currentTimeMillis();
            log.info(
                    "Killing the active master of job {}; current attempt highest checkpoint {},"
                            + " superseded attempt highest checkpoint {}",
                    jobId,
                    currentAttemptHighestId,
                    supersededAttemptHighestId);
            masterNode1.shutdown();
            masterNode1 = null;
            awaitClusterSize(masterNode2, 2);

            // Observe the real selection performed by the recovering master and require it to be
            // the exact state of the held write.
            TakeoverRead takeoverRead = awaitTakeoverRead(sequenceBeforeShutdown, jobId);
            Assertions.assertEquals(
                    currentAttempt,
                    takeoverRead.getAttempt(),
                    "The takeover read must happen while the current restore attempt is the active"
                            + " one. Recorded events: "
                            + StaleCheckpointStorageProbe.describe());
            Assertions.assertTrue(
                    selectsCurrentAttemptWrite(
                            takeoverRead.getCheckpointId(),
                            takeoverRead.getStateFingerprint(),
                            expectedCurrentWrite),
                    "After a master failover the recovering master must resume from the current"
                            + " restore attempt's newest durable state: checkpoint "
                            + expectedCurrentWrite.getCheckpointId()
                            + " of attempt "
                            + currentAttempt
                            + " with state fingerprint "
                            + expectedCurrentWrite.getStateFingerprint()
                            + ", but it selected checkpoint "
                            + takeoverRead.getCheckpointId()
                            + " with state fingerprint "
                            + takeoverRead.getStateFingerprint()
                            + ". The superseded attempt's states, including its copy of checkpoint"
                            + " "
                            + currentAttemptHighestId
                            + " and its highest checkpoint "
                            + supersededAttemptHighestId
                            + ", were written before this restore and must not be resumed. Recorded"
                            + " events: "
                            + StaleCheckpointStorageProbe.describe()
                            + "; failover started at "
                            + failoverStart);

            // The recovered coordinator resumes the id sequence after the state it restored.
            StoreEvent firstRecoveredWrite = awaitFirstStoreAfter(takeoverRead);
            long firstRecoveredCheckpointId = firstRecoveredWrite.getCheckpointId();
            Assertions.assertEquals(
                    takeoverRead.getCheckpointId() + 1,
                    firstRecoveredCheckpointId,
                    "The recovered job must continue from the checkpoint it restored ("
                            + takeoverRead.getCheckpointId()
                            + ") plus one, but its first stored checkpoint was "
                            + firstRecoveredCheckpointId
                            + ". Recorded events: "
                            + StaleCheckpointStorageProbe.describe());
            Assertions.assertTrue(
                    firstRecoveredCheckpointId > currentAttemptHighestId,
                    "The recovered job must continue beyond the current attempt's last checkpoint"
                            + " "
                            + currentAttemptHighestId
                            + ", but the first recovered checkpoint was "
                            + firstRecoveredCheckpointId
                            + ". Recorded events: "
                            + StaleCheckpointStorageProbe.describe());
            Assertions.assertTrue(
                    firstRecoveredCheckpointId <= supersededAttemptHighestId,
                    "After a master failover the job must resume from the current restore attempt's"
                            + " newest checkpoint ("
                            + currentAttemptHighestId
                            + " or a later current-attempt checkpoint), not from the superseded"
                            + " attempt's checkpoint "
                            + supersededAttemptHighestId
                            + " which has a higher id but was written before this restore. The"
                            + " first recovered checkpoint was "
                            + firstRecoveredCheckpointId
                            + ", i.e. the recovered checkpoint-id counter started at "
                            + (firstRecoveredCheckpointId - 1)
                            + ". Recorded events: "
                            + StaleCheckpointStorageProbe.describe()
                            + "; failover started at "
                            + failoverStart);

            awaitJobStatus(attempt2, JobStatus.RUNNING);

            // WARN on purpose: the module's test logging keeps the root logger at WARN, so this
            // line is visible in a CI log and records the ids the contract was checked against.
            log.warn(
                    "Failover recovery contract held for job {}: savepoint {}, superseded"
                            + " attempt's highest checkpoint {}, current attempt's newest checkpoint"
                            + " {} (state fingerprint {}), first recovered checkpoint {}",
                    jobId,
                    savepointId,
                    supersededAttemptHighestId,
                    currentAttemptHighestId,
                    expectedCurrentWrite.getStateFingerprint(),
                    firstRecoveredCheckpointId);
        } finally {
            // Unblock a store that is still held before the nodes are torn down.
            StaleCheckpointStorageProbe.releaseHeldStore();
            if (engineClient != null) {
                engineClient.close();
            }
            if (masterNode1 != null) {
                masterNode1.shutdown();
            }
            if (masterNode2 != null) {
                masterNode2.shutdown();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
            StaleCheckpointFailingSinkWriter.reset();
            FileUtils.deleteDirectory(namespace.toFile());
        }
    }

    private static SeaTunnelConfig newClusterConfig(String clusterName, Path namespace) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        // The REST endpoint is irrelevant for this contract and would contend for the fixed port.
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots large enough for the single chained pipeline and its enumerator, so the job
        // starts immediately instead of waiting for admission.
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(8);

        CheckpointStorageConfig storageConfig =
                config.getEngineConfig().getCheckpointConfig().getStorage();
        storageConfig.setStorage(StaleCheckpointTrackingStorageFactory.IDENTIFIER);
        storageConfig.getStoragePluginConfig().put("namespace", namespace.toString());
        // Keep retention away from the checkpoints under test: the contract needs the superseded
        // attempt's higher ids to stay stored while the current attempt runs.
        storageConfig.setMaxRetainedCheckpoints(50);
        return config;
    }

    /**
     * Whether the selected state is the exact state of the expected write.
     *
     * <p>A checkpoint id alone is ambiguous: the superseded attempt stored a different state under
     * the same id. The state fingerprint, which covers the serialized {@code PipelineState} bytes,
     * decides which of the stored states was taken.
     */
    private static boolean selectsCurrentAttemptWrite(
            long selectedCheckpointId, String selectedStateFingerprint, StoreEvent expected) {
        return expected.getCheckpointId() == selectedCheckpointId
                && expected.getStateFingerprint().equals(selectedStateFingerprint);
    }

    /** Asserts that the oracle rejects {@code stale}, i.e. that the oracle is lineage sensitive. */
    private static void assertSelectionRejected(
            StoreEvent stale, StoreEvent expected, String description) {
        Assertions.assertFalse(
                selectsCurrentAttemptWrite(
                        stale.getCheckpointId(), stale.getStateFingerprint(), expected),
                "The lineage oracle must reject "
                        + description
                        + " (checkpoint "
                        + stale.getCheckpointId()
                        + " of attempt "
                        + stale.getAttempt()
                        + " with state fingerprint "
                        + stale.getStateFingerprint()
                        + "): the expected recovery point is checkpoint "
                        + expected.getCheckpointId()
                        + " of attempt "
                        + expected.getAttempt()
                        + " with state fingerprint "
                        + expected.getStateFingerprint()
                        + ". Recorded events: "
                        + StaleCheckpointStorageProbe.describe());
    }

    /** Waits for a durable checkpoint of {@code attempt} above the given id. */
    private static void awaitStoredCheckpointAbove(
            long attempt, long minExclusiveCheckpointId, String description) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            long highest = highestStoredIdOfAttempt(attempt);
                            Assertions.assertTrue(
                                    highest > minExclusiveCheckpointId,
                                    "Waiting for a checkpoint of the "
                                            + description
                                            + " (attempt "
                                            + attempt
                                            + ") above id "
                                            + minExclusiveCheckpointId
                                            + " but the highest durable id is "
                                            + highest
                                            + ". Recorded events: "
                                            + StaleCheckpointStorageProbe.describe());
                        });
    }

    /** Returns the highest durable checkpoint id stored by {@code attempt}. */
    private static long highestStoredIdOfAttempt(long attempt) {
        return StaleCheckpointStorageProbe.storeEvents().stream()
                .filter(event -> event.getAttempt() == attempt)
                .mapToLong(StoreEvent::getCheckpointId)
                .max()
                .orElse(-1L);
    }

    /** Returns the store event of {@code attempt} that stored the given checkpoint id. */
    private static StoreEvent requireStoreEvent(
            long attempt, long checkpointId, String description) {
        List<StoreEvent> matches =
                StaleCheckpointStorageProbe.storeEvents().stream()
                        .filter(event -> event.getAttempt() == attempt)
                        .filter(event -> event.getCheckpointId() == checkpointId)
                        .collect(Collectors.toList());
        Assertions.assertEquals(
                1,
                matches.size(),
                "Expected exactly one durable checkpoint "
                        + checkpointId
                        + " of the "
                        + description
                        + " (attempt "
                        + attempt
                        + "), but found "
                        + matches
                        + ". Recorded events: "
                        + StaleCheckpointStorageProbe.describe());
        return matches.get(0);
    }

    /** Waits for the next write of the current attempt to reach its publication boundary. */
    private static StoreEvent awaitHeldStore(String description) {
        AtomicReference<StoreEvent> held = new AtomicReference<>();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            StoreEvent event = StaleCheckpointStorageProbe.heldStore();
                            Assertions.assertNotNull(
                                    event,
                                    "Waiting for the "
                                            + description
                                            + " to be published and held. Recorded events: "
                                            + StaleCheckpointStorageProbe.describe());
                            held.set(event);
                        });
        return held.get();
    }

    /**
     * Waits for the checkpoint selection performed by the recovering master after {@code
     * fromSequence}.
     */
    private static TakeoverRead awaitTakeoverRead(long fromSequence, long jobId) {
        String job = String.valueOf(jobId);
        AtomicReference<TakeoverRead> observed = new AtomicReference<>();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            TakeoverRead read =
                                    StaleCheckpointStorageProbe.takeoverReads().stream()
                                            .filter(
                                                    candidate ->
                                                            candidate.getSequence() > fromSequence)
                                            .filter(candidate -> job.equals(candidate.getJobId()))
                                            .min(
                                                    Comparator.comparingLong(
                                                            TakeoverRead::getSequence))
                                            .orElse(null);
                            Assertions.assertNotNull(
                                    read,
                                    "Waiting for the recovering master to select a checkpoint of job"
                                            + " "
                                            + jobId
                                            + " after sequence "
                                            + fromSequence
                                            + ". Recorded events: "
                                            + StaleCheckpointStorageProbe.describe());
                            observed.set(read);
                        });
        return observed.get();
    }

    /**
     * Waits for the first checkpoint stored by the storage instance that served the takeover read,
     * i.e. by the coordinator that took over, and returns its event.
     *
     * <p>The sequence recorded with the read orders it before every write of the recovered
     * coordinator; the storage instance restricts the search to the surviving member, so a write of
     * the stopped master that was still in flight cannot be mistaken for the first recovered one.
     */
    private static StoreEvent awaitFirstStoreAfter(TakeoverRead read) {
        AtomicReference<StoreEvent> observed = new AtomicReference<>();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            StoreEvent earliest =
                                    StaleCheckpointStorageProbe.storeEvents().stream()
                                            .filter(
                                                    event ->
                                                            event.getSequence()
                                                                    > read.getSequence())
                                            .filter(
                                                    event ->
                                                            event.getStorageInstance()
                                                                    == read.getStorageInstance())
                                            .min(Comparator.comparingLong(StoreEvent::getSequence))
                                            .orElse(null);
                            Assertions.assertNotNull(
                                    earliest,
                                    "Waiting for the coordinator that took over (storage instance "
                                            + read.getStorageInstance()
                                            + ") to store its first checkpoint. Recorded events: "
                                            + StaleCheckpointStorageProbe.describe());
                            observed.set(earliest);
                        });
        return observed.get();
    }

    private static void awaitSavepoint(SeaTunnelClient engineClient, long jobId)
            throws InterruptedException {
        // SeaTunnelClient#savePointJob blocks until the savepoint resolves; run it on a worker so a
        // stuck DOING_SAVEPOINT state surfaces as a bounded failure instead of hanging the suite.
        CompletableFuture<Void> savepoint =
                CompletableFuture.runAsync(() -> engineClient.savePointJob(jobId));
        try {
            savepoint.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw new AssertionError("The savepoint request of job " + jobId + " failed", e);
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "The savepoint request of job "
                            + jobId
                            + " did not resolve within "
                            + STATE_TIMEOUT_SECONDS
                            + "s",
                    e);
        }
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize, node.getCluster().getMembers().size()));
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "Unexpected job status for job " + jobProxy.getJobId()));
    }

    /** Waits until the latest checkpoint for {@code restoreMode} is above the given id. */
    private static JobPipelineCheckpointData awaitCheckpointAbove(
            JobClient jobClient,
            long jobId,
            RestoreMode restoreMode,
            long minExclusiveCheckpointId,
            String description) {
        AtomicLong observed = new AtomicLong(-1L);
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobPipelineCheckpointData> checkpoints =
                                    jobClient.getCheckpointData(jobId, restoreMode);
                            JobPipelineCheckpointData newest =
                                    checkpoints.stream()
                                            .filter(data -> data.getPipelineId() == PIPELINE_ID)
                                            .max(
                                                    Comparator.comparingLong(
                                                            JobPipelineCheckpointData
                                                                    ::getCheckpointId))
                                            .orElse(null);
                            Assertions.assertNotNull(
                                    newest,
                                    "No "
                                            + restoreMode
                                            + " checkpoint for the "
                                            + description
                                            + " of job "
                                            + jobId
                                            + ": "
                                            + checkpoints);
                            Assertions.assertTrue(
                                    newest.getCheckpointId() > minExclusiveCheckpointId,
                                    "Waiting for a "
                                            + description
                                            + " checkpoint above id "
                                            + minExclusiveCheckpointId
                                            + " but the latest is "
                                            + newest.getCheckpointId());
                            observed.set(newest.getCheckpointId());
                        });
        JobPipelineCheckpointData result =
                jobClient.getCheckpointData(jobId, restoreMode).stream()
                        .filter(data -> data.getPipelineId() == PIPELINE_ID)
                        .filter(data -> data.getCheckpointId() == observed.get())
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new AssertionError(
                                                "Checkpoint "
                                                        + observed.get()
                                                        + " disappeared before it could be"
                                                        + " inspected"));
        if (restoreMode == RestoreMode.SAVEPOINT) {
            Assertions.assertEquals(
                    CheckpointType.SAVEPOINT_TYPE,
                    result.getCheckpointType(),
                    "A stop-with-savepoint must persist a savepoint record");
        }
        return result;
    }
}
