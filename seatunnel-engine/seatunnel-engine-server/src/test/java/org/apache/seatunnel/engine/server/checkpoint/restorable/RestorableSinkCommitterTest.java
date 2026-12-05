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

package org.apache.seatunnel.engine.server.checkpoint.restorable;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.CommitInfoStateKeys;
import org.apache.seatunnel.engine.server.checkpoint.RestoreRunRecord;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.mockito.Mockito;

import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

/**
 * A sink with only a plain committer commits a checkpoint's transaction from task memory after the
 * checkpoint completed. These tests fail that commit once and check what the automatic recovery
 * does: a {@link org.apache.seatunnel.api.sink.RestorableSinkCommitter} commits the restored
 * checkpoint's transaction again, any other plain committer behaves as before.
 */
@DisabledOnOs(OS.WINDOWS)
public class RestorableSinkCommitterTest
        extends AbstractSeaTunnelServerTest<RestorableSinkCommitterTest> {

    private static final String RESTORABLE_CONF = "stream_fake_to_restorable_commit_sink.conf";
    private static final String PLAIN_CONF = "stream_fake_to_plain_commit_sink.conf";
    private static final String RESTORABLE_ONE_RETRY_CONF =
            "stream_fake_to_restorable_commit_sink_one_retry.conf";
    /** Checkpoints every 10 minutes, so a savepoint is the run's only checkpoint. */
    private static final String RESTORABLE_SAVEPOINT_CONF =
            "stream_fake_to_restorable_commit_sink_savepoint.conf";

    /** FakeSource row.num of the configs. */
    private static final int ROWS = 20;

    private static final long TIMEOUT_SECONDS = 120L;

    private Long jobId;

    @BeforeEach
    void resetStore() {
        CommitTestStore.reset();
    }

    @AfterEach
    void cancelJob() {
        if (jobId != null && !server.getCoordinatorService().getJobStatus(jobId).isEndState()) {
            server.getCoordinatorService().cancelJob(jobId).join();
        }
        jobId = null;
    }

    @Test
    void testFailedCommitIsCommittedAgainOnRecovery() throws Exception {
        CommitTestStore.failFirstCommitWithRows = true;
        start(RESTORABLE_CONF);

        awaitCommittedRows(ROWS);
        long failed = CommitTestStore.failedCheckpointId;
        Assertions.assertTrue(failed > 0, "the injected commit failure must have happened");
        Assertions.assertFalse(CommitTestStore.failedRows.isEmpty());
        // The recovery restored the checkpoint whose commit failed, and the commit info it
        // committed again is that checkpoint's own.
        Assertions.assertTrue(
                CommitTestStore.restoredWriterCheckpointIds.contains(failed),
                "writer restored from " + CommitTestStore.restoredWriterCheckpointIds);
        Assertions.assertEquals(
                CommitTestStore.restoredWriterCheckpointIds.subList(0, 1),
                CommitTestStore.restoreCommitCheckpointIds.subList(0, 1));
        Assertions.assertEquals(failed, CommitTestStore.restoreCommitCheckpointIds.get(0));
        Assertions.assertEquals(
                CommitTestStore.failedRows, CommitTestStore.committedTxns.get(failed + "/0"));
        assertEveryRowCommittedOnce();
        Assertions.assertEquals(
                JobStatus.RUNNING, server.getCoordinatorService().getJobStatus(jobId));
    }

    @Test
    void testRetryableRestoreCommitFailure() throws Exception {
        CommitTestStore.failFirstCommitWithRows = true;
        CommitTestStore.restoreCommitFailuresLeft.set(1);
        start(RESTORABLE_CONF);

        awaitCommittedRows(ROWS);
        long failed = CommitTestStore.failedCheckpointId;
        // The first recovery attempt failed in restoreCommit, the next one committed.
        Assertions.assertEquals(2, CommitTestStore.restoreCommitCalls.get());
        Assertions.assertEquals(
                CommitTestStore.failedRows, CommitTestStore.committedTxns.get(failed + "/0"));
        assertEveryRowCommittedOnce();
        Assertions.assertEquals(
                JobStatus.RUNNING, server.getCoordinatorService().getJobStatus(jobId));
    }

    @Test
    void testTerminalRestoreCommitFailureFailsTheJob() {
        CommitTestStore.failFirstCommitWithRows = true;
        CommitTestStore.restoreCommitFailuresLeft.set(-1);
        start(RESTORABLE_ONE_RETRY_CONF);

        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.FAILED,
                                        server.getCoordinatorService().getJobStatus(jobId)));
        // job.retry.times = 1: one recovery attempt, its restoreCommit threw, the job failed
        // instead of continuing without the checkpoint's rows.
        Assertions.assertEquals(1, CommitTestStore.restoreCommitCalls.get());
        Assertions.assertNull(
                CommitTestStore.committedTxns.get(CommitTestStore.failedCheckpointId + "/0"));
    }

    @Test
    void testPlainCommitterKeepsTodaysBehavior() throws Exception {
        CommitTestStore.failFirstCommitWithRows = true;
        start(PLAIN_CONF);

        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        ROWS,
                                        CommitTestStore.committedRows.size()
                                                + CommitTestStore.failedRows.size()));
        awaitCommitAfterLastRestore();
        // Not opted in: no commit info is stored or replayed, the failed transaction stays lost.
        Assertions.assertEquals(0, CommitTestStore.restoreCommitCalls.get());
        Assertions.assertNull(
                CommitTestStore.committedTxns.get(CommitTestStore.failedCheckpointId + "/0"));
        Assertions.assertEquals(
                ROWS - CommitTestStore.failedRows.size(), CommitTestStore.committedRows.size());
    }

    /**
     * {@code -r} from savepoint K, whose transaction holds rows and was committed when K completed:
     * neither the restore nor a pipeline restore before K+1 completes commits K again, the run's
     * restore record is in the job state map while it runs and is removed when it ends with a
     * savepoint or is cancelled.
     */
    @Test
    void testRestoredCheckpointIsNotCommittedAgain() throws Exception {
        jobId = System.currentTimeMillis();
        startJob(jobId, RESTORABLE_SAVEPOINT_CONF, false);
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(() -> CommitTestStore.writtenRows.get() >= 2);
        server.getCoordinatorService().savePoint(jobId).join();
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.SAVEPOINT_DONE,
                                        server.getCoordinatorService().getJobStatus(jobId)));
        Assertions.assertEquals(1, CommitTestStore.committedTxns.size());
        String savepointTxn = CommitTestStore.committedTxns.keySet().iterator().next();
        long savepoint = Long.parseLong(savepointTxn.substring(0, savepointTxn.indexOf('/')));
        Assertions.assertFalse(CommitTestStore.committedTxns.get(savepointTxn).isEmpty());
        int committedBeforeRestore = CommitTestStore.committedRows.size();

        CommitTestStore.failFirstRestoredWriter = true;
        startJob(jobId, RESTORABLE_SAVEPOINT_CONF, true);
        // The first restored writer fails, the pipeline restores K again.
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        Arrays.asList(savepoint, savepoint),
                                        CommitTestStore.restoredWriterCheckpointIds));
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        server.getCoordinatorService().getJobStatus(jobId)));
        // A restore commits again before it restores the writer, so both restores seen above are
        // past that point. No checkpoint follows here (interval 10 minutes), so no commit either.
        Assertions.assertEquals(0, CommitTestStore.restoreCommitCalls.get());
        Assertions.assertEquals(committedBeforeRestore, CommitTestStore.committedRows.size());
        IMap<Object, Object> jobState =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        String restoreRunKey = "checkpoint_state_" + jobId + "_1_restore_run";
        RestoreRunRecord firstRun = (RestoreRunRecord) jobState.get(restoreRunKey);
        Assertions.assertEquals(savepoint, firstRun.getBaselineCheckpointId());

        // The run ends with a savepoint once its tasks write again: its record is removed.
        int writtenAfterRestore = CommitTestStore.writtenRows.get();
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(() -> CommitTestStore.writtenRows.get() > writtenAfterRestore);
        server.getCoordinatorService().savePoint(jobId).join();
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.SAVEPOINT_DONE,
                                        server.getCoordinatorService().getJobStatus(jobId)));
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(() -> Assertions.assertFalse(jobState.containsKey(restoreRunKey)));

        // A new run from that savepoint has its own record, removed when it is cancelled.
        startJob(jobId, RESTORABLE_SAVEPOINT_CONF, true);
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        server.getCoordinatorService().getJobStatus(jobId)));
        RestoreRunRecord secondRun = (RestoreRunRecord) jobState.get(restoreRunKey);
        Assertions.assertTrue(secondRun.getBaselineCheckpointId() > savepoint);
        Assertions.assertNotEquals(firstRun.getRunToken(), secondRun.getRunToken());
        server.getCoordinatorService().cancelJob(jobId).join();
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(() -> Assertions.assertFalse(jobState.containsKey(restoreRunKey)));
    }

    @Test
    void testWorkerLostBeforeCommitIsCommittedOnRecovery() throws Exception {
        CommitTestStore.blockFirstCommitWithRows = true;
        String cluster = TestUtils.getClusterName("RestorableSinkCommitterTest_workerLoss");
        List<HazelcastInstanceImpl> nodes = new ArrayList<>();
        Long lossJobId = null;
        SeaTunnelServer masterServer = null;
        try {
            HazelcastInstanceImpl master =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(nodeConfig(cluster));
            nodes.add(master);
            nodes.add(SeaTunnelServerStarter.createWorkerHazelcastInstance(nodeConfig(cluster)));
            nodes.add(SeaTunnelServerStarter.createWorkerHazelcastInstance(nodeConfig(cluster)));
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, master.getCluster().getMembers().size()));
            masterServer = master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

            lossJobId = master.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
            LogicalDag dag =
                    TestUtils.createTestLogicalPlan(
                            RESTORABLE_CONF, "testWorkerLostBeforeCommit", lossJobId);
            JobImmutableInformation info =
                    new JobImmutableInformation(
                            lossJobId,
                            "Test",
                            master.getSerializationService(),
                            dag,
                            Collections.emptyList(),
                            Collections.emptyList());
            masterServer
                    .getCoordinatorService()
                    .submitJob(
                            lossJobId,
                            master.getSerializationService().toData(info),
                            info.isStartWithSavePoint())
                    .join();

            // The checkpoint completed and its commit started on a worker; lose that worker.
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> CommitTestStore.blockedCommitThread != null);
            String thread = CommitTestStore.blockedCommitThread;
            HazelcastInstanceImpl lost =
                    nodes.stream()
                            .filter(node -> thread.startsWith("hz." + node.getName() + "."))
                            .findFirst()
                            .orElseThrow(() -> new AssertionError("no node runs " + thread));
            Assertions.assertNotSame(master, lost, "the commit must run on a worker");
            lost.getLifecycleService().terminate();

            awaitCommittedRows(ROWS);
            long blocked = CommitTestStore.failedCheckpointId;
            Assertions.assertTrue(CommitTestStore.restoreCommitCheckpointIds.contains(blocked));
            Assertions.assertTrue(CommitTestStore.restoredWriterCheckpointIds.contains(blocked));
            Assertions.assertEquals(
                    CommitTestStore.failedRows, CommitTestStore.committedTxns.get(blocked + "/0"));
            assertEveryRowCommittedOnce();
        } finally {
            CommitTestStore.releaseBlockedCommit.countDown();
            if (masterServer != null && lossJobId != null) {
                masterServer.getCoordinatorService().cancelJob(lossJobId);
            }
            nodes.forEach(node -> node.getLifecycleService().terminate());
        }
    }

    private static SeaTunnelConfig nodeConfig(String cluster) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(cluster);
        return config;
    }

    private void start(String conf) {
        jobId = System.currentTimeMillis();
        startJob(jobId, conf, false);
    }

    private void awaitCommittedRows(int rows) {
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals(rows, CommitTestStore.committedRows.size()));
        awaitCommitAfterLastRestore();
    }

    /**
     * Waits until a checkpoint newer than the last writer restore and the failed checkpoint has
     * been committed. A restore commits its checkpoint again before it restores the writer, so
     * after this no commit of that restore can still be pending.
     */
    private static void awaitCommitAfterLastRestore() {
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(
                        () ->
                                CommitTestStore.lastRestoredCheckpointId() >= 0
                                        && CommitTestStore.lastCommittedCheckpointId()
                                                > Math.max(
                                                        CommitTestStore.lastRestoredCheckpointId(),
                                                        CommitTestStore.failedCheckpointId));
    }

    private static void assertEveryRowCommittedOnce() {
        List<String> committed = new ArrayList<>(CommitTestStore.committedRows);
        Assertions.assertEquals(ROWS, committed.size(), "rows committed: " + committed);
        Assertions.assertEquals(
                ROWS, new HashSet<>(committed).size(), "a row was committed twice: " + committed);
    }

    /**
     * The commit information key follows the sink's declaration only. Deciding it creates no
     * committer, and a restorable committer without the declaration (Kafka without EXACTLY_ONCE,
     * Doris without 2PC) keeps the plain path.
     */
    @Test
    void testCommitInfoKeyFollowsTheSinkDeclaration() throws Exception {
        CommitTestSink declared = Mockito.spy(new CommitTestSink("declared", true));
        CommitTestSink plain = Mockito.spy(new CommitTestSink("plain", false));
        CommitTestSink undeclared = Mockito.spy(new CommitTestSink("undeclared", true));
        Mockito.doReturn(false).when(undeclared).isCommitRestorable();

        Assertions.assertTrue(CommitInfoStateKeys.hasCommitInfo(sinkAction(declared)));
        Assertions.assertFalse(CommitInfoStateKeys.hasCommitInfo(sinkAction(plain)));
        Assertions.assertFalse(CommitInfoStateKeys.hasCommitInfo(sinkAction(undeclared)));
        Mockito.verify(declared, Mockito.never()).createCommitter();
        Mockito.verify(plain, Mockito.never()).createCommitter();
        Mockito.verify(undeclared, Mockito.never()).createCommitter();
    }

    private static SinkAction<?, ?, ?, ?> sinkAction(CommitTestSink sink) {
        return new SinkAction<>(1L, "sink", sink, Collections.emptySet(), Collections.emptySet());
    }
}
