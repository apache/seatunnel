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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Guards the documented terminal-state retention window ({@code state-cleanup-delay-ms}) and the
 * way a savepoint restore of the same job id interacts with it.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> A Zeta job does not disappear from
 * the distributed maps the moment it reaches a terminal state. {@code JobMaster#cleanJob()} stores
 * the finished job state in the history map, then writes a {@link JobCleanupRecord} tombstone into
 * {@code engine_pendingJobCleanup} and schedules the removal of the job-level, pipeline-level,
 * task-group-level and checkpoint-coordinator entries of {@code engine_runningJobState} only after
 * {@code state-cleanup-delay-ms} (60000 ms by default). That window is what lets a late
 * asynchronous observer still read the terminal state instead of a missing map entry, and it is
 * what makes a same-id savepoint restore admissible right after the previous attempt stopped: the
 * restore consumes the stale tombstone instead of waiting for it. If the window is dropped, late
 * observers and an immediate restore race a missing state entry. If the tombstone is not consumed
 * by the restore, the old timer can later delete the restored attempt's job info, job status,
 * pipeline status and checkpoint-coordinator state while it is still running - the job keeps its
 * in-memory {@code JobMaster} status and keeps checkpointing, so the damage is silent until the
 * next master switch or checkpoint-history read. If the timer never fires, every terminal job leaks
 * its state maps forever.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code JobStateCleanupDelayTest} and
 * {@code CoordinatorServiceJobCleanupTest} drive {@code processPendingJobCleanup(...)} directly
 * with fabricated records and fabricated job info; they never run a job, never let {@code
 * cleanJob()} build the record from a real physical plan, and never exercise the real timer. The
 * split-cluster failover tests deliberately raise {@code state-cleanup-delay-ms} to ten minutes so
 * the timer cannot fire during the test, and {@code SavepointRestoreIT} restores long before the
 * default sixty-second window can matter. No existing test observes the retention window, the
 * restore that happens inside it, or the removal at its end.
 *
 * <p><b>What this test proves.</b> One real master + worker cluster runs an unbounded
 * checkpointable sequence into a transactional local-file sink with {@code state-cleanup-delay-ms}
 * shortened to twelve seconds. The first attempt is stopped with a real savepoint; while the
 * tombstone is provably inside its window the test asserts the job info, job status, pipeline
 * status, checkpoint coordinator state and the pending cleanup record are all still readable. The
 * same job id is then restored inside that window: the restore must be admitted (not rejected as
 * "waiting for terminal state cleanup"), must consume the previous attempt's tombstone, and must
 * own a new initialization timestamp. After the previous attempt's deadline has passed, the
 * restored attempt must still be RUNNING with its own job info, status and a checkpoint newer than
 * the savepoint, so the old timer cannot have touched it. Finally the restored attempt is
 * cancelled, its tombstone is asserted to stay for its own full window and to be removed exactly
 * once afterwards, while the finished-job history still reports the terminal status.
 */
@Slf4j
public class TerminalStateCleanupWindowIT {

    private static final String TEMPLATE_CONF =
            "state-cleanup-window/stream_checkpointable_sequence_to_localfile_cleanup_window_template.conf";

    /**
     * Shortened retention window. Long enough for a savepoint restore to be submitted and reach
     * RUNNING inside the previous attempt's window, short enough to keep the test bounded.
     */
    private static final long STATE_CLEANUP_DELAY_MS = TimeUnit.SECONDS.toMillis(12);

    /** Margin used when asserting that a retention window is still open. */
    private static final long WINDOW_MARGIN_MS = TimeUnit.SECONDS.toMillis(3);

    /** Safety margin after a deadline before the state must be gone. */
    private static final long CLEANUP_MARGIN_MS = TimeUnit.SECONDS.toMillis(2);

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;
    private static final long CHECKPOINT_TIMEOUT_SECONDS = 120L;
    private static final long CLEANUP_TIMEOUT_SECONDS = 120L;

    /** Bound for the distributed state entry to follow a terminal status observed in memory. */
    private static final long TOMBSTONE_PROPAGATION_TIMEOUT_SECONDS = 10L;

    @Test
    public void testTerminalTombstoneWindowAndRestoreInsideIt() throws Exception {
        String testCaseName = "testTerminalTombstoneWindowAndRestoreInsideIt";
        String testClusterName = "TerminalStateCleanupWindowIT_" + System.currentTimeMillis();
        Path sinkDir =
                Paths.get(
                        System.getProperty("user.dir"),
                        "target",
                        "state-cleanup-window-" + System.currentTimeMillis());
        Path confFile =
                Paths.get("/tmp/test_conf", testCaseName + "-" + System.nanoTime() + ".conf");
        Files.createDirectories(sinkDir);
        Files.createDirectories(confFile.getParent());
        Map<String, String> values = new HashMap<>();
        values.put("sink_path", sinkDir.toString());
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, values, confFile.toString());

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy sourceProxy = null;
        ClientJobProxy restoredProxy = null;
        try {
            masterNode =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 2);
            awaitWorkersRegistered(masterNode, 1);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.getJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            sourceProxy =
                    engineClient
                            .createExecutionContext(
                                    confFile.toString(),
                                    jobConfig,
                                    getSeaTunnelConfig(testClusterName))
                            .execute();
            long jobId = sourceProxy.getJobId();
            awaitJobStatus(sourceProxy, JobStatus.RUNNING);
            awaitCompletedCheckpoint(jobClient, jobId, 0L);

            // Terminal transition #1: stop with a real savepoint, which leaves the same terminal
            // tombstone a FINISHED or CANCELED job would leave.
            jobClient.savePointJob(jobId);
            awaitJobStatus(sourceProxy, JobStatus.SAVEPOINT_DONE);
            awaitJobState(masterNode, jobId, JobStatus.SAVEPOINT_DONE, "after the savepoint");
            long savepointCheckpointId =
                    latestCheckpointId(jobClient, jobId, RestoreMode.SAVEPOINT);

            JobCleanupRecord sourceRecord = awaitCleanupRecord(masterNode, jobId);
            long sourceDeadline = sourceRecord.getCreateTimeMillis() + STATE_CLEANUP_DELAY_MS;
            Assertions.assertEquals(
                    JobStatus.SAVEPOINT_DONE,
                    sourceRecord.getFinalStatus(),
                    "The tombstone must record the terminal status of the stopped attempt");
            Assertions.assertTrue(
                    sourceDeadline > System.currentTimeMillis() + WINDOW_MARGIN_MS,
                    "The retention window must still be open after the savepoint, but the deadline is "
                            + sourceDeadline
                            + " and it is now "
                            + System.currentTimeMillis());
            assertTombstoneRetained(
                    masterNode,
                    jobId,
                    JobStatus.SAVEPOINT_DONE,
                    sourceRecord,
                    "after the savepoint");

            // Terminal transition #2: restore the same job id while the previous attempt's
            // tombstone is still pending. The restore is the documented exception to the "waiting
            // for terminal state cleanup" admission check and must consume the stale tombstone.
            Assertions.assertTrue(
                    System.currentTimeMillis() < sourceDeadline,
                    "The restore must be submitted inside the previous attempt's retention window");
            restoredProxy =
                    engineClient
                            .restoreExecutionContext(
                                    confFile.toString(),
                                    jobConfig,
                                    getSeaTunnelConfig(testClusterName),
                                    jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId, restoredProxy.getJobId(), "A savepoint restore must keep the job id");
            awaitJobStatus(restoredProxy, JobStatus.RUNNING);
            awaitCleanupRecordRemoved(masterNode, jobId);
            JobInfo restoredInfo = runningJobInfo(masterNode).get(jobId);
            Assertions.assertNotNull(
                    restoredInfo, "The restore must leave its own job info entry behind");
            Assertions.assertNotEquals(
                    sourceRecord.getOwnerInitializationTimestamp(),
                    restoredInfo.getInitializationTimestamp(),
                    "The restored attempt must own a new initialization timestamp, otherwise the"
                            + " stale tombstone cannot be told apart from the live attempt");
            awaitJobState(masterNode, jobId, JobStatus.RUNNING, "after the restore");
            log.info(
                    "Restored job {} inside the retention window; the restore consumed the previous"
                            + " tombstone and owns initialization timestamp {} (was {})",
                    jobId,
                    restoredInfo.getInitializationTimestamp(),
                    sourceRecord.getOwnerInitializationTimestamp());

            // The previous attempt's deadline passes while the restored attempt is running. Its
            // state must be untouched: the consumed tombstone must not be re-armed, and the live
            // attempt must keep its job info, status and checkpoint progress.
            long checkpointBeforeDeadline = latestCheckpointId(jobClient, jobId, RestoreMode.NONE);
            sleepUntil(sourceDeadline + CLEANUP_MARGIN_MS);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    restoredProxy.getJobStatus(),
                    "The restored attempt must still be RUNNING after the previous attempt's"
                            + " cleanup deadline");
            JobInfo infoAfterOldDeadline = runningJobInfo(masterNode).get(jobId);
            Assertions.assertNotNull(
                    infoAfterOldDeadline,
                    "The previous attempt's tombstone must not remove the restored attempt's job"
                            + " info");
            Assertions.assertEquals(
                    restoredInfo.getInitializationTimestamp(),
                    infoAfterOldDeadline.getInitializationTimestamp(),
                    "The restored attempt's job info must not be replaced or removed by the"
                            + " previous attempt's cleanup");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    runningJobState(masterNode).get(jobId),
                    "The previous attempt's tombstone must not remove the restored attempt's job"
                            + " status");
            Assertions.assertFalse(
                    pendingJobCleanup(masterNode).containsKey(jobId),
                    "The consumed tombstone must not be re-armed by its old timer");
            long checkpointAfterOldDeadline =
                    awaitCompletedCheckpoint(jobClient, jobId, checkpointBeforeDeadline);
            Assertions.assertTrue(
                    checkpointAfterOldDeadline > savepointCheckpointId,
                    "The restored attempt must checkpoint above the savepoint it was restored from");
            log.info(
                    "Restored job {} is still RUNNING {} ms after the previous attempt's deadline and"
                            + " completed checkpoint {}",
                    jobId,
                    System.currentTimeMillis() - sourceDeadline,
                    checkpointAfterOldDeadline);

            // Terminal transition #3: cancel the restored attempt and prove its own tombstone is
            // kept for its own full window and removed exactly once afterwards.
            jobClient.cancelJob(jobId);
            awaitJobStatus(restoredProxy, JobStatus.CANCELED);
            awaitJobState(masterNode, jobId, JobStatus.CANCELED, "after the cancel");
            JobCleanupRecord restoredRecord = awaitCleanupRecord(masterNode, jobId);
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    restoredRecord.getFinalStatus(),
                    "The restored attempt's tombstone must record CANCELED");
            Assertions.assertEquals(
                    restoredInfo.getInitializationTimestamp(),
                    restoredRecord.getOwnerInitializationTimestamp(),
                    "The restored attempt's tombstone must be owned by the restored attempt");
            long restoredDeadline = restoredRecord.getCreateTimeMillis() + STATE_CLEANUP_DELAY_MS;
            Assertions.assertTrue(
                    restoredDeadline > System.currentTimeMillis() + WINDOW_MARGIN_MS,
                    "The restored attempt's retention window must still be open, but the deadline"
                            + " is "
                            + restoredDeadline
                            + " and it is now "
                            + System.currentTimeMillis());
            assertTombstoneRetained(
                    masterNode, jobId, JobStatus.CANCELED, restoredRecord, "after the cancel");

            sleepUntil(restoredDeadline - WINDOW_MARGIN_MS);
            assertTombstoneRetained(
                    masterNode,
                    jobId,
                    JobStatus.CANCELED,
                    restoredRecord,
                    "just before the retention window expires");

            sleepUntil(restoredDeadline + CLEANUP_MARGIN_MS);
            awaitTombstoneCleaned(masterNode, jobId, restoredRecord);
            log.info(
                    "Tombstone of job {} was cleaned after its own {} ms retention window",
                    jobId,
                    STATE_CLEANUP_DELAY_MS);

            // Cleaning the live tombstone must not drop the finished-job history: an operator can
            // still query the terminal status of the job after its distributed state is gone.
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    seaTunnelServer(masterNode).getCoordinatorService().getJobStatus(jobId),
                    "The finished-job history must still report the terminal status after the live"
                            + " tombstone was cleaned");
        } finally {
            cancelQuietly(restoredProxy);
            cancelQuietly(sourceProxy);
            if (engineClient != null) {
                engineClient.close();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
            if (masterNode != null) {
                masterNode.shutdown();
            }
            deleteQuietly(confFile);
            deleteQuietly(sinkDir);
        }
    }

    private static void assertTombstoneRetained(
            HazelcastInstanceImpl masterNode,
            long jobId,
            JobStatus expectedStatus,
            JobCleanupRecord record,
            String phase) {
        JobInfo jobInfo = runningJobInfo(masterNode).get(jobId);
        Assertions.assertNotNull(
                jobInfo,
                "The terminal job info must stay readable "
                        + phase
                        + ", but engine_runningJobInfo"
                        + " has no entry for job "
                        + jobId);
        Assertions.assertEquals(
                record.getOwnerInitializationTimestamp(),
                jobInfo.getInitializationTimestamp(),
                "The retained job info must belong to the attempt that owns the tombstone "
                        + phase);
        Assertions.assertEquals(
                expectedStatus,
                runningJobState(masterNode).get(jobId),
                "The terminal job status must stay readable " + phase);
        Assertions.assertTrue(
                stateTimestamps(masterNode).containsKey(jobId),
                "The terminal job status timestamps must stay readable " + phase);
        JobCleanupRecord currentRecord = pendingJobCleanup(masterNode).get(jobId);
        Assertions.assertNotNull(
                currentRecord, "The pending cleanup record must stay readable " + phase);
        Assertions.assertEquals(
                expectedStatus,
                currentRecord.getFinalStatus(),
                "The retained cleanup record must keep the terminal status " + phase);
        Assertions.assertEquals(
                record.getOwnerInitializationTimestamp(),
                currentRecord.getOwnerInitializationTimestamp(),
                "The retained cleanup record must keep its owner " + phase);
        Assertions.assertEquals(
                record.getCreateTimeMillis(),
                currentRecord.getCreateTimeMillis(),
                "The retained cleanup record must keep its deadline " + phase);

        IMap<Object, Object> stateMap = runningJobState(masterNode);
        for (Object key : record.getStateKeys()) {
            if (isRetainedStateKey(jobId, key)) {
                Assertions.assertTrue(
                        stateMap.containsKey(key),
                        "The tombstone must retain the state entry "
                                + key
                                + " ("
                                + key.getClass().getSimpleName()
                                + ") "
                                + phase);
            }
        }
    }

    /**
     * Only the entries the engine really writes for every attempt are asserted: the job status and
     * the pipeline statuses. The record also lists task-group locations and checkpoint-coordinator
     * keys, but those are captured from the physical plan and are removed by the coordinator's own
     * shutdown, so their presence is not part of the retention contract; the cleanup assertion
     * below still requires every recorded key to be gone at the deadline.
     */
    private static boolean isRetainedStateKey(long jobId, Object key) {
        if (key instanceof PipelineLocation) {
            return true;
        }
        return key instanceof Long && ((Long) key) == jobId;
    }

    private static void awaitTombstoneCleaned(
            HazelcastInstanceImpl masterNode, long jobId, JobCleanupRecord record) {
        Awaitility.await()
                .atMost(CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertFalse(
                                    pendingJobCleanup(masterNode).containsKey(jobId),
                                    "The pending cleanup record of job "
                                            + jobId
                                            + " must be removed after its deadline");
                            Assertions.assertFalse(
                                    runningJobInfo(masterNode).containsKey(jobId),
                                    "The terminal job info of job "
                                            + jobId
                                            + " must be removed after its deadline");
                            Assertions.assertFalse(
                                    runningJobState(masterNode).containsKey(jobId),
                                    "The terminal job status of job "
                                            + jobId
                                            + " must be removed after its deadline");
                            Assertions.assertFalse(
                                    stateTimestamps(masterNode).containsKey(jobId),
                                    "The terminal job status timestamps of job "
                                            + jobId
                                            + " must be removed after its deadline");
                            for (Object key : record.getStateKeys()) {
                                Assertions.assertFalse(
                                        runningJobState(masterNode).containsKey(key),
                                        "The state entry "
                                                + key
                                                + " must be removed after the cleanup deadline");
                            }
                        });
    }

    private static JobCleanupRecord awaitCleanupRecord(
            HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNotNull(
                                        pendingJobCleanup(masterNode).get(jobId),
                                        "Waiting for the pending cleanup record of job " + jobId));
        return pendingJobCleanup(masterNode).get(jobId);
    }

    private static void awaitCleanupRecordRemoved(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        pendingJobCleanup(masterNode).containsKey(jobId),
                                        "A savepoint restore must consume the previous attempt's"
                                                + " pending cleanup record of job "
                                                + jobId));
    }

    /**
     * Waits briefly for the distributed job status. The state entry is written before the cleanup
     * record, so a bounded wait only absorbs the propagation lag; a regression that removes the
     * terminal tombstone immediately fails here with the retention message instead of waiting for
     * the full job timeout.
     */
    private static void awaitJobState(
            HazelcastInstanceImpl masterNode, long jobId, JobStatus expected, String phase) {
        Awaitility.await()
                .atMost(TOMBSTONE_PROPAGATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        runningJobState(masterNode).get(jobId),
                                        "The terminal job status must stay readable "
                                                + phase
                                                + " inside the retention window"));
    }

    private static long awaitCompletedCheckpoint(
            JobClient jobClient, long jobId, long minimumExclusiveCheckpointId) {
        Awaitility.await()
                .atMost(CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            long latest = latestCheckpointId(jobClient, jobId, RestoreMode.NONE);
                            Assertions.assertTrue(
                                    latest > minimumExclusiveCheckpointId,
                                    "Waiting for a completed checkpoint above "
                                            + minimumExclusiveCheckpointId
                                            + " for job "
                                            + jobId
                                            + ", latest is "
                                            + latest);
                        });
        return latestCheckpointId(jobClient, jobId, RestoreMode.NONE);
    }

    private static long latestCheckpointId(
            JobClient jobClient, long jobId, RestoreMode restoreMode) {
        List<JobPipelineCheckpointData> checkpoints =
                jobClient.getCheckpointData(jobId, restoreMode);
        return checkpoints == null
                ? 0L
                : checkpoints.stream()
                        .mapToLong(JobPipelineCheckpointData::getCheckpointId)
                        .max()
                        .orElse(0L);
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        jobProxy.getJobStatus(),
                                        "Waiting for job status " + expected));
    }

    private static void sleepUntil(long timestampMillis) throws InterruptedException {
        long remaining = timestampMillis - System.currentTimeMillis();
        if (remaining > 0) {
            Thread.sleep(remaining);
        }
    }

    private static void cancelQuietly(ClientJobProxy proxy) {
        if (proxy == null) {
            return;
        }
        try {
            if (!proxy.getJobStatus().isEndState()) {
                proxy.cancelJob();
            }
        } catch (Exception e) {
            log.warn("Failed to cancel job {}: {}", proxy.getJobId(), e.getMessage());
        }
    }

    private static IMap<Long, JobInfo> runningJobInfo(HazelcastInstanceImpl node) {
        return node.getMap(Constant.IMAP_RUNNING_JOB_INFO);
    }

    private static IMap<Object, Object> runningJobState(HazelcastInstanceImpl node) {
        return node.getMap(Constant.IMAP_RUNNING_JOB_STATE);
    }

    private static IMap<Object, Long[]> stateTimestamps(HazelcastInstanceImpl node) {
        return node.getMap(Constant.IMAP_STATE_TIMESTAMPS);
    }

    private static IMap<Long, JobCleanupRecord> pendingJobCleanup(HazelcastInstanceImpl node) {
        return node.getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expected) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected, node.getCluster().getMembers().size()));
    }

    private static void awaitWorkersRegistered(
            HazelcastInstanceImpl masterNode, int expectedWorkers) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer server = seaTunnelServer(masterNode);
                            Assertions.assertNotNull(
                                    server.getCoordinatorService(),
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    server.getCoordinatorService()
                                            .getResourceManager()
                                            .workerCount(Collections.emptyMap()),
                                    "Waiting for every worker to register its slots");
                        });
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().setStateCleanupDelayMillis(STATE_CLEANUP_DELAY_MS);
        return seaTunnelConfig;
    }

    private static void deleteQuietly(Path path) {
        if (path == null || !Files.exists(path)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(path)) {
            paths.sorted(Comparator.reverseOrder())
                    .forEach(
                            current -> {
                                try {
                                    Files.deleteIfExists(current);
                                } catch (IOException e) {
                                    log.warn("Failed to delete {}: {}", current, e.getMessage());
                                }
                            });
        } catch (IOException e) {
            log.warn("Failed to clean up {}: {}", path, e.getMessage());
        }
    }
}
