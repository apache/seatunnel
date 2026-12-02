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
import org.apache.seatunnel.engine.server.CoordinatorService;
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
 * Guards the terminal-state retention window ({@code state-cleanup-delay-ms}) across an active
 * master switch.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> A terminal Zeta job is kept readable
 * for {@code state-cleanup-delay-ms} and then its job info, job/pipeline status entries, state
 * timestamps and checkpoint-coordinator state are removed by the delayed cleanup. The window is
 * described by a {@link JobCleanupRecord} in {@code engine_pendingJobCleanup}, and the timer that
 * enforces it lives in the memory of the active master. When the active master changes, the new
 * master reconstructs that timer in two places: {@code CoordinatorService#initCoordinatorService}
 * calls {@code reschedulePendingJobCleanup()} for every record it finds, and {@code
 * restoreJobFromMasterActiveSwitch} either re-schedules a terminal job that still has a record or
 * cleans it immediately as a zombie when it has none. If the re-arm is dropped, every terminal job
 * leaks its distributed state forever. If the re-arm restarts the window from the switch time, the
 * documented retention is silently extended per failover. If the re-armed timer ignores the
 * record's owner, it can delete the state of an attempt that was restored from the same job id
 * inside the window - the job keeps running and keeps checkpointing, so the damage is silent until
 * the next master switch.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * SplitClusterTerminalZombieJobMasterSwitchIT} raises {@code state-cleanup-delay-ms} to ten minutes
 * and removes the tombstone itself, so it only covers the <em>no record</em> zombie branch. {@code
 * SplitClusterPendingJobLifecycleFailoverIT#testTerminalJobCleanupSkipsWorkerWaitAfterMasterSwitch}
 * does the same to prove that the zombie pre-filter skips the worker-wait loop. {@code
 * JobStateCleanupDelayTest} and {@code CoordinatorServiceJobCleanupTest} call the cleanup methods
 * directly with fabricated records and never switch the active master. The single-master retention
 * window, including a restore inside it, is covered by a separate test; nothing covers a window
 * that was opened before the switch and must survive it.
 *
 * <p><b>What this test proves.</b> A split cluster (two master-only members and one worker) runs
 * two real streaming jobs with a checkpointable reader and a transactional local-file sink. Both
 * are stopped with a real savepoint, which leaves a real terminal tombstone with a shortened forty
 * second window. The records are readable from the standby master before the switch, and after the
 * active master is shut down the surviving master must (1) keep both records with their original
 * {@code createTime} - the deadline is not restarted - together with the job info and terminal
 * status of both attempts; (2) still reject a fresh submit of one of those job ids as "waiting for
 * terminal state cleanup", so the guard is live and not a stale map entry; (3) admit a same-id
 * savepoint restore of the other job inside the window, consume its record and give the restored
 * attempt its own initialization timestamp; (4) remove the untouched job's tombstone exactly at its
 * <em>original</em> deadline while the restored attempt, whose own old deadline also passes, stays
 * RUNNING with its own state and a checkpoint above the savepoint; (5) the finished-job history of
 * the expired job still reports its terminal status; and (6) cancelling the restored attempt on the
 * new master arms its own tombstone, owned by the restored attempt, with its own deadline.
 */
@Slf4j
public class TerminalCleanupWindowFailoverIT {

    private static final String TEMPLATE_CONF =
            "master-switch-cleanup-window/stream_checkpointable_sequence_to_localfile_template.conf";

    /**
     * Shortened retention window, long enough for the job that is restored to be submitted and
     * reach RUNNING inside the other job's window after the switch, short enough to keep the test
     * bounded.
     */
    private static final long STATE_CLEANUP_DELAY_MS = TimeUnit.SECONDS.toMillis(40);

    /** Margin used when asserting that a retention window is still open. */
    private static final long WINDOW_MARGIN_MS = TimeUnit.SECONDS.toMillis(5);

    /** Safety margin after a deadline before the state must be gone. */
    private static final long CLEANUP_MARGIN_MS = TimeUnit.SECONDS.toMillis(2);

    /**
     * How long after the original deadline the tombstone may still be readable. The re-armed timer
     * is scheduled for the remaining delay, so anything close to a full window here means the
     * surviving master restarted the window instead of inheriting its deadline.
     */
    private static final long CLEANUP_DEADLINE_TOLERANCE_SECONDS = 10L;

    /**
     * Window that must still be open at the switch. The switch is deliberately delayed until this
     * much of the window is left: a master that restarts the window on promotion then cleans the
     * tombstone a full remaining-window later, which is far outside the deadline tolerance.
     */
    private static final long SWITCH_WINDOW_MS = TimeUnit.SECONDS.toMillis(18);

    private static final int HISTORY_EXPIRE_MINUTES = 10;

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;
    private static final long CHECKPOINT_TIMEOUT_SECONDS = 120L;
    private static final long TOMBSTONE_TIMEOUT_SECONDS = 30L;

    @Test
    public void testTerminalTombstoneSurvivesMasterSwitch() throws Exception {
        String testCaseName = "testTerminalTombstoneSurvivesMasterSwitch";
        String testClusterName = "TerminalCleanupWindowFailoverIT_" + System.currentTimeMillis();
        Path sinkDirRestored =
                Paths.get(
                        System.getProperty("user.dir"),
                        "target",
                        "master-switch-cleanup-restored-" + System.currentTimeMillis());
        Path sinkDirExpired =
                Paths.get(
                        System.getProperty("user.dir"),
                        "target",
                        "master-switch-cleanup-expired-" + System.currentTimeMillis());
        Path restoredConf =
                Paths.get(
                        "/tmp/test_conf",
                        testCaseName + "-restored-" + System.nanoTime() + ".conf");
        Path expiredConf =
                Paths.get(
                        "/tmp/test_conf", testCaseName + "-expired-" + System.nanoTime() + ".conf");
        Files.createDirectories(sinkDirRestored);
        Files.createDirectories(sinkDirExpired);
        Files.createDirectories(restoredConf.getParent());
        Map<String, String> values = new HashMap<>();
        values.put("sink_path", sinkDirRestored.toString());
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, values, restoredConf.toString());
        values.put("sink_path", sinkDirExpired.toString());
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, values, expiredConf.toString());

        SeaTunnelConfig masterOneConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterTwoConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig clientSeaTunnelConfig = getSeaTunnelConfig(testClusterName);

        HazelcastInstanceImpl masterOne = null;
        HazelcastInstanceImpl masterTwo = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy expiredJob = null;
        ClientJobProxy restoredSourceJob = null;
        ClientJobProxy restoredJob = null;
        try {
            masterOne = SeaTunnelServerStarter.createMasterHazelcastInstance(masterOneConfig);
            masterTwo = SeaTunnelServerStarter.createMasterHazelcastInstance(masterTwoConfig);
            awaitClusterSize(masterOne, 2);
            HazelcastInstanceImpl activeMaster = awaitActiveMaster(masterOne, masterTwo);
            HazelcastInstanceImpl standbyMaster = activeMaster == masterOne ? masterTwo : masterOne;

            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            awaitClusterSize(masterOne, 3);
            awaitWorkersRegistered(activeMaster, 1);
            log.info(
                    "Split cluster formed: active master {}, standby master {}",
                    activeMaster.node.address,
                    standbyMaster.node.address);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.getJobClient();

            // Terminal transition #1: a job whose window has to expire after the switch. It is
            // created first so its deadline is earlier than the restored job's.
            expiredJob =
                    engineClient
                            .createExecutionContext(
                                    expiredConf.toString(),
                                    jobConfig("cleanup-window-expired"),
                                    clientSeaTunnelConfig)
                            .execute();
            long expiredJobId = expiredJob.getJobId();
            awaitJobStatus(expiredJob, JobStatus.RUNNING);
            awaitCompletedCheckpoint(jobClient, expiredJobId, 0L);
            jobClient.savePointJob(expiredJobId);
            awaitJobStatus(expiredJob, JobStatus.SAVEPOINT_DONE);
            awaitJobState(
                    activeMaster, expiredJobId, JobStatus.SAVEPOINT_DONE, "after the savepoint");
            JobCleanupRecord expiredRecord = awaitCleanupRecord(activeMaster, expiredJobId);
            long expiredDeadline = expiredRecord.getCreateTimeMillis() + STATE_CLEANUP_DELAY_MS;
            Assertions.assertEquals(
                    JobStatus.SAVEPOINT_DONE,
                    expiredRecord.getFinalStatus(),
                    "The tombstone must record the terminal status of the stopped attempt");

            // Terminal transition #2: the job that is restored inside its own window after the
            // switch. Stopping it last leaves the largest remaining window.
            restoredSourceJob =
                    engineClient
                            .createExecutionContext(
                                    restoredConf.toString(),
                                    jobConfig("cleanup-window-restored"),
                                    clientSeaTunnelConfig)
                            .execute();
            long restoredJobId = restoredSourceJob.getJobId();
            awaitJobStatus(restoredSourceJob, JobStatus.RUNNING);
            awaitCompletedCheckpoint(jobClient, restoredJobId, 0L);
            jobClient.savePointJob(restoredJobId);
            awaitJobStatus(restoredSourceJob, JobStatus.SAVEPOINT_DONE);
            awaitJobState(
                    activeMaster, restoredJobId, JobStatus.SAVEPOINT_DONE, "after the savepoint");
            JobCleanupRecord restoredSourceRecord = awaitCleanupRecord(activeMaster, restoredJobId);
            long restoredSourceDeadline =
                    restoredSourceRecord.getCreateTimeMillis() + STATE_CLEANUP_DELAY_MS;
            long restoreSavepointId =
                    latestCheckpointId(jobClient, restoredJobId, RestoreMode.SAVEPOINT);
            Assertions.assertTrue(
                    restoredSourceDeadline > System.currentTimeMillis() + SWITCH_WINDOW_MS,
                    "The restored job's window must be long enough for the switch and the restore,"
                            + " but the deadline is "
                            + restoredSourceDeadline
                            + " and it is now "
                            + System.currentTimeMillis());

            // Both tombstones are already replicated to the standby master, which is the copy the
            // new active master will inspect after the switch.
            assertTombstoneRetained(
                    standbyMaster,
                    expiredJobId,
                    JobStatus.SAVEPOINT_DONE,
                    expiredRecord,
                    "on the standby master before the switch");
            assertTombstoneRetained(
                    standbyMaster,
                    restoredJobId,
                    JobStatus.SAVEPOINT_DONE,
                    restoredSourceRecord,
                    "on the standby master before the switch");

            // The switch itself. It is delayed until only a slice of the window is left, so a
            // master that restarts the window instead of inheriting its deadline is visible well
            // outside the deadline tolerance below. The old master's delayed-cleanup timer dies
            // with it, so everything that deletes state afterwards is the surviving master's
            // inherited bookkeeping.
            sleepUntil(Math.min(expiredDeadline, restoredSourceDeadline) - SWITCH_WINDOW_MS);
            Assertions.assertTrue(
                    System.currentTimeMillis() < expiredDeadline,
                    "The switch must still happen inside the expired job's window");
            activeMaster.shutdown();
            awaitClusterSize(standbyMaster, 2);
            awaitActiveMasterIs(standbyMaster);
            awaitWorkersRegistered(standbyMaster, 1);
            log.info(
                    "Master switch completed: active master is now {}", standbyMaster.node.address);

            // (1) The surviving master keeps both records with the original deadline and keeps the
            // terminal state readable for the rest of the window.
            assertTombstoneRetained(
                    standbyMaster,
                    expiredJobId,
                    JobStatus.SAVEPOINT_DONE,
                    expiredRecord,
                    "after the switch");
            assertTombstoneRetained(
                    standbyMaster,
                    restoredJobId,
                    JobStatus.SAVEPOINT_DONE,
                    restoredSourceRecord,
                    "after the switch");
            Assertions.assertTrue(
                    System.currentTimeMillis() < expiredDeadline,
                    "The expired job's window must still be open after the switch, but its"
                            + " deadline is "
                            + expiredDeadline
                            + " and it is now "
                            + System.currentTimeMillis());

            // (2) The tombstone is not just a stale map entry: the surviving master still refuses
            // a fresh submit of the same job id with the terminal-cleanup reason.
            assertFreshSubmitRejected(
                    engineClient,
                    expiredConf.toString(),
                    clientSeaTunnelConfig,
                    expiredJobId,
                    "waiting for terminal state cleanup");
            assertTombstoneRetained(
                    standbyMaster,
                    expiredJobId,
                    JobStatus.SAVEPOINT_DONE,
                    expiredRecord,
                    "after the rejected fresh submit");

            // (3) A same-id savepoint restore inside the window is admitted by the new master and
            // consumes the previous attempt's record.
            Assertions.assertTrue(
                    System.currentTimeMillis() < restoredSourceDeadline,
                    "The restore must be submitted inside the previous attempt's retention window,"
                            + " which closes at "
                            + restoredSourceDeadline
                            + " and it is now "
                            + System.currentTimeMillis());
            restoredJob =
                    engineClient
                            .restoreExecutionContext(
                                    restoredConf.toString(),
                                    jobConfig("cleanup-window-restored"),
                                    clientSeaTunnelConfig,
                                    restoredJobId)
                            .execute();
            Assertions.assertEquals(
                    restoredJobId,
                    restoredJob.getJobId(),
                    "A savepoint restore must keep the job id");
            awaitJobStatus(restoredJob, JobStatus.RUNNING);
            awaitCleanupRecordRemoved(standbyMaster, restoredJobId);
            JobInfo restoredInfo = runningJobInfo(standbyMaster).get(restoredJobId);
            Assertions.assertNotNull(
                    restoredInfo, "The restore must leave its own job info entry behind");
            Assertions.assertNotEquals(
                    restoredSourceRecord.getOwnerInitializationTimestamp(),
                    restoredInfo.getInitializationTimestamp(),
                    "The restored attempt must own a new initialization timestamp, otherwise the"
                            + " inherited tombstone cannot be told apart from the live attempt");
            awaitJobState(standbyMaster, restoredJobId, JobStatus.RUNNING, "after the restore");
            long checkpointBeforeDeadline =
                    latestCheckpointId(jobClient, restoredJobId, RestoreMode.NONE);

            // (4) The untouched job's window closes at its original deadline, and the restored
            // attempt survives both its own old deadline and the sibling cleanup.
            sleepUntil(expiredDeadline + CLEANUP_MARGIN_MS);
            awaitTombstoneCleaned(standbyMaster, expiredJobId, expiredRecord);
            Assertions.assertEquals(
                    JobStatus.SAVEPOINT_DONE,
                    seaTunnelServer(standbyMaster)
                            .getCoordinatorService()
                            .getJobStatus(expiredJobId),
                    "The finished-job history must still report the terminal status after the live"
                            + " tombstone was cleaned on the new master");
            log.info(
                    "Tombstone of job {} was cleaned by the new master after its original {} ms"
                            + " window",
                    expiredJobId,
                    STATE_CLEANUP_DELAY_MS);

            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    restoredJob.getJobStatus(),
                    "The restored attempt must still be RUNNING after the expired job's cleanup"
                            + " deadline");
            JobInfo infoAfterDeadlines = runningJobInfo(standbyMaster).get(restoredJobId);
            Assertions.assertNotNull(
                    infoAfterDeadlines,
                    "The inherited timer must not remove the restored attempt's job info");
            Assertions.assertEquals(
                    restoredInfo.getInitializationTimestamp(),
                    infoAfterDeadlines.getInitializationTimestamp(),
                    "The restored attempt's job info must not be replaced or removed by cleanup");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    runningJobState(standbyMaster).get(restoredJobId),
                    "The inherited timer must not remove the restored attempt's job status");
            Assertions.assertFalse(
                    pendingJobCleanup(standbyMaster).containsKey(restoredJobId),
                    "The consumed tombstone must not be re-armed for the restored attempt");

            sleepUntil(restoredSourceDeadline + CLEANUP_MARGIN_MS);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    restoredJob.getJobStatus(),
                    "The restored attempt must still be RUNNING after its own previous attempt's"
                            + " cleanup deadline");
            long checkpointAfterDeadlines =
                    awaitCompletedCheckpoint(jobClient, restoredJobId, checkpointBeforeDeadline);
            Assertions.assertTrue(
                    checkpointAfterDeadlines > restoreSavepointId,
                    "The restored attempt must checkpoint above the savepoint it was restored from");

            // (6) Cancelling the restored attempt on the new master arms its own tombstone, owned
            // by the restored attempt and with its own deadline.
            jobClient.cancelJob(restoredJobId);
            awaitJobStatus(restoredJob, JobStatus.CANCELED);
            awaitJobState(standbyMaster, restoredJobId, JobStatus.CANCELED, "after the cancel");
            JobCleanupRecord restoredRecord = awaitCleanupRecord(standbyMaster, restoredJobId);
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
                    "The restored attempt's retention window must be open, but the deadline is "
                            + restoredDeadline
                            + " and it is now "
                            + System.currentTimeMillis());
            assertTombstoneRetained(
                    standbyMaster,
                    restoredJobId,
                    JobStatus.CANCELED,
                    restoredRecord,
                    "after the cancel on the new master");
        } finally {
            cancelQuietly(restoredJob);
            cancelQuietly(restoredSourceJob);
            cancelQuietly(expiredJob);
            if (engineClient != null) {
                engineClient.close();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
            if (masterTwo != null) {
                masterTwo.shutdown();
            }
            if (masterOne != null) {
                masterOne.shutdown();
            }
            deleteQuietly(restoredConf);
            deleteQuietly(expiredConf);
            deleteQuietly(sinkDirRestored);
            deleteQuietly(sinkDirExpired);
        }
    }

    private static JobConfig jobConfig(String jobName) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        return jobConfig;
    }

    /**
     * Submits the same job id again without a restore and requires the coordinator's terminal
     * cleanup guard to reject it. Rejecting for any other reason (for example the finished-job
     * metrics check) would mean the guard did not survive the master switch.
     */
    private static void assertFreshSubmitRejected(
            SeaTunnelClient engineClient,
            String confPath,
            SeaTunnelConfig seaTunnelConfig,
            long jobId,
            String expectedReason) {
        Exception thrown =
                Assertions.assertThrows(
                        Exception.class,
                        () ->
                                engineClient
                                        .createExecutionContext(
                                                confPath,
                                                null,
                                                jobConfig("cleanup-window-expired-retry"),
                                                seaTunnelConfig,
                                                jobId)
                                        .execute(),
                        "A fresh submit of a job id inside its terminal cleanup window must be"
                                + " rejected");
        String message = collectMessages(thrown);
        Assertions.assertTrue(
                message.contains(expectedReason),
                "The submit must be rejected because the job is waiting for terminal state cleanup,"
                        + " but the failure was: "
                        + message);
    }

    private static String collectMessages(Throwable throwable) {
        StringBuilder builder = new StringBuilder();
        Throwable current = throwable;
        while (current != null) {
            builder.append(current.toString()).append(" | ");
            current = current.getCause();
        }
        return builder.toString();
    }

    private static void assertTombstoneRetained(
            HazelcastInstanceImpl node,
            long jobId,
            JobStatus expectedStatus,
            JobCleanupRecord record,
            String phase) {
        JobInfo jobInfo = runningJobInfo(node).get(jobId);
        Assertions.assertNotNull(
                jobInfo,
                "The terminal job info must stay readable "
                        + phase
                        + ", but engine_runningJobInfo has no entry for job "
                        + jobId);
        Assertions.assertEquals(
                record.getOwnerInitializationTimestamp(),
                jobInfo.getInitializationTimestamp(),
                "The retained job info must belong to the attempt that owns the tombstone "
                        + phase);
        Assertions.assertEquals(
                expectedStatus,
                runningJobState(node).get(jobId),
                "The terminal job status must stay readable " + phase);
        Assertions.assertTrue(
                stateTimestamps(node).containsKey(jobId),
                "The terminal job status timestamps must stay readable " + phase);
        JobCleanupRecord currentRecord = pendingJobCleanup(node).get(jobId);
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
                "The surviving master must keep the original deadline instead of restarting the"
                        + " retention window "
                        + phase);
        Assertions.assertEquals(
                record.getStateKeys(),
                currentRecord.getStateKeys(),
                "The retained cleanup record must keep the state keys it has to remove " + phase);
        IMap<Object, Object> stateMap = runningJobState(node);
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
            HazelcastInstanceImpl node, long jobId, JobCleanupRecord record) {
        Awaitility.await()
                .atMost(CLEANUP_DEADLINE_TOLERANCE_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertFalse(
                                    pendingJobCleanup(node).containsKey(jobId),
                                    "The pending cleanup record of job "
                                            + jobId
                                            + " must be removed after its deadline by the new active"
                                            + " master");
                            Assertions.assertFalse(
                                    runningJobInfo(node).containsKey(jobId),
                                    "The terminal job info of job "
                                            + jobId
                                            + " must be removed after its deadline");
                            Assertions.assertFalse(
                                    runningJobState(node).containsKey(jobId),
                                    "The terminal job status of job "
                                            + jobId
                                            + " must be removed after its deadline");
                            Assertions.assertFalse(
                                    stateTimestamps(node).containsKey(jobId),
                                    "The terminal job status timestamps of job "
                                            + jobId
                                            + " must be removed after its deadline");
                            for (Object key : record.getStateKeys()) {
                                Assertions.assertFalse(
                                        runningJobState(node).containsKey(key),
                                        "The state entry "
                                                + key
                                                + " must be removed after the cleanup deadline");
                            }
                        });
    }

    private static JobCleanupRecord awaitCleanupRecord(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNotNull(
                                        pendingJobCleanup(node).get(jobId),
                                        "Waiting for the pending cleanup record of job " + jobId));
        return pendingJobCleanup(node).get(jobId);
    }

    private static void awaitCleanupRecordRemoved(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        pendingJobCleanup(node).containsKey(jobId),
                                        "A savepoint restore must consume the previous attempt's"
                                                + " pending cleanup record of job "
                                                + jobId));
    }

    /**
     * Waits briefly for the distributed job status. The state entry is written before the cleanup
     * record, so a bounded wait only absorbs the propagation lag; a regression that removes the
     * terminal tombstone immediately fails here instead of waiting for the full job timeout.
     */
    private static void awaitJobState(
            HazelcastInstanceImpl node, long jobId, JobStatus expected, String phase) {
        Awaitility.await()
                .atMost(TOMBSTONE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        runningJobState(node).get(jobId),
                                        "The job status must be readable "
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

    private static CoordinatorService coordinatorService(HazelcastInstanceImpl node) {
        return seaTunnelServer(node).getCoordinatorService();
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

    /** Waits until the given master-only member owns the active coordinator. */
    private static void awaitActiveMasterIs(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        isCoordinatorActive(node),
                                        "Waiting for the surviving master to become active"));
    }

    /**
     * Waits until exactly one of the given master-only members owns an active coordinator and
     * returns it.
     */
    private static HazelcastInstanceImpl awaitActiveMaster(
            HazelcastInstanceImpl first, HazelcastInstanceImpl second) {
        final HazelcastInstanceImpl[] found = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            found[0] = activeMasterOf(first, second);
                            Assertions.assertNotNull(
                                    found[0], "Waiting for exactly one active coordinator");
                        });
        return found[0];
    }

    private static HazelcastInstanceImpl activeMasterOf(
            HazelcastInstanceImpl first, HazelcastInstanceImpl second) {
        HazelcastInstanceImpl candidate = null;
        int activeCount = 0;
        for (HazelcastInstanceImpl node : new HazelcastInstanceImpl[] {first, second}) {
            if (node == null || !node.getLifecycleService().isRunning()) {
                continue;
            }
            if (isCoordinatorActive(node)) {
                candidate = node;
                activeCount++;
            }
        }
        return activeCount == 1 ? candidate : null;
    }

    private static boolean isCoordinatorActive(HazelcastInstanceImpl node) {
        try {
            return coordinatorService(node).isCoordinatorActive();
        } catch (Exception e) {
            return false;
        }
    }

    private static void awaitWorkersRegistered(
            HazelcastInstanceImpl masterNode, int expectedWorkers) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            CoordinatorService coordinatorService = coordinatorService(masterNode);
                            Assertions.assertNotNull(
                                    coordinatorService,
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    coordinatorService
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
        seaTunnelConfig.getEngineConfig().setHistoryJobExpireMinutes(HISTORY_EXPIRE_MINUTES);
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
