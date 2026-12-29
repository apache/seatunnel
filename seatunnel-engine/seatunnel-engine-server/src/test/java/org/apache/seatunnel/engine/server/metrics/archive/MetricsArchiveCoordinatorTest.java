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

package org.apache.seatunnel.engine.server.metrics.archive;

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;

import com.hazelcast.internal.metrics.MetricConsumer;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.DefaultMetricDescriptorSupplier;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Coordinator archive tests covering B-1/B-2, handover interruption breakpoints, multi-pipeline
 * commit barrier, per-pipeline savepoint isolation and attachment, multi-hop worker cleanup & claim
 * release, bounded anti-starvation sweep, and immediate predecessor receipt compaction.
 */
public class MetricsArchiveCoordinatorTest
        extends AbstractSeaTunnelServerTest<MetricsArchiveCoordinatorTest> {

    private MetricsArchiveCoordinator newCoordinator(String suffix, long skewMs, int maxBytes) {
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_archive_" + suffix);
        IMap<Object, Object> groupMap = instance.getMap("test_group_state_" + suffix);
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_archive_" + suffix);
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_baseline_" + suffix);
        return new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, skewMs, maxBytes);
    }

    @Test
    public void testB1MultiHopRedeployHandoverAndFailoverBetweenDeleteAndCursorAdvance() {
        long skewMs = 5_000L;
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_b1");
        IMap<Object, Object> groupMap = instance.getMap("test_group_b1");
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_b1");
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_b1");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, skewMs, 512 * 1024);

        long jobId = 1001L;
        String runId = "run-b1";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);
        long t0 = 10_000L;

        Assertions.assertEquals(
                RunArchiveEntryProcessor.Outcome.APPLIED,
                coordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null));
        Assertions.assertEquals(
                RunArchiveEntryProcessor.Outcome.APPLIED,
                coordinator.authorizePipelineDispatch(
                        runId, jobId, 1, 1L, Collections.singleton(loc), false));

        // Attempt 1 (executionId=101, D=20_000): reports 600 rows before failure.
        Assertions.assertTrue(
                coordinator.authorizeAndPrepareAttempt(
                        runId, 1, loc, 1L, 1, 101L, "worker-1", 20_000L, t0, true));
        TerminalMetricsSummary s101 =
                buildCounterSummary("s-101", loc, 600L, MetricsQuality.COMPLETE);
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.ACCEPTED,
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 1),
                        ExecutionReceiptEntryProcessor.acceptSample(101L, s101)));

        // Attempt 1 -> 2 (executionId=102, D=25_000): handover 600, attempt 2 reports 30 rows.
        Assertions.assertTrue(
                coordinator.replaceGroupExecutionWithHandover(
                        runId, 1, loc, 2L, 1, 101L, 2, 102L, "worker-2", 25_000L, 12_000L));
        // Idempotent replay after simulated mid-flight failover MUST NOT double-count 600.
        Assertions.assertTrue(
                coordinator.replaceGroupExecutionWithHandover(
                        runId, 1, loc, 2L, 1, 101L, 2, 102L, "worker-2", 25_000L, 12_500L));

        TerminalMetricsSummary s102 =
                buildCounterSummary("s-102", loc, 30L, MetricsQuality.COMPLETE);
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.ACCEPTED,
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 2),
                        ExecutionReceiptEntryProcessor.acceptSample(102L, s102)));

        // Attempt 2 -> 3 (executionId=103, D=30_000): handover 630, attempt 3 reports 7 rows ->
        // total 637.
        Assertions.assertTrue(
                coordinator.replaceGroupExecutionWithHandover(
                        runId, 1, loc, 3L, 2, 102L, 3, 103L, "worker-3", 30_000L, 15_000L));
        TerminalMetricsSummary s103 =
                buildCounterSummary("s-103", loc, 7L, MetricsQuality.COMPLETE);
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.ACCEPTED,
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 3),
                        ExecutionReceiptEntryProcessor.acceptSample(103L, s103)));

        // Archive pipeline 1 and verify accumulated total = 600 + 30 + 7 = 637 (no double count).
        PipelineHistoryRecord history = coordinator.archivePipeline(runId, 1, "FINISHED", 18_000L);
        Assertions.assertNotNull(history);
        Assertions.assertEquals(PipelineHistoryRecord.Status.READY, history.getStatus());
        Assertions.assertEquals(MetricsQuality.COMPLETE, history.getQuality());
        Assertions.assertEquals(637L, decodeSinkWriteCount(history.getCompressedMetricsBlob()));

        PipelineWorkRecord workAfterArchive =
                (PipelineWorkRecord) pipeMap.get(new PipelineWorkRecord.Key(runId, 1));
        Assertions.assertEquals(
                PipelineWorkRecord.Stage.CLEANUP_COMPACTED, workAfterArchive.getStage());
        Assertions.assertEquals(3, workAfterArchive.getMaxAttemptSeq(loc));
        Assertions.assertEquals(1, workAfterArchive.getReclaimCursor(loc));
        GroupStateRecord groupTombstone =
                (GroupStateRecord) groupMap.get(new GroupStateRecord.Key(runId, loc));
        Assertions.assertEquals(GroupStateRecord.Phase.CLOSED_TOMBSTONE, groupTombstone.getPhase());

        Set<String> cleanedTargets = ConcurrentHashMap.newKeySet();
        AtomicInteger workerCleanCalls = new AtomicInteger(0);
        MetricsArchiveCoordinator.WorkerContextCleaner cleaner =
                (rId, l, seq, execId, uuid, canFree) -> {
                    workerCleanCalls.incrementAndGet();
                    cleanedTargets.add(seq + ":" + execId + ":" + uuid + ":" + canFree);
                    return true;
                };

        // Before D + skew (at 24_999 < 20_000 + 5_000): physical deletion denied, Receipt 1
        // compacted, Work kept; worker targets not yet freed with canFreeClaim=true.
        AtomicBoolean liveSnapshotsRemoved = new AtomicBoolean();
        Assertions.assertTrue(
                coordinator
                        .listCompactedWorkKeysForSweep(24_999L, 10)
                        .contains(new PipelineWorkRecord.Key(runId, 1)));
        Assertions.assertFalse(
                coordinator.reclaimPipelineWorkStep(
                        runId,
                        1,
                        24_999L,
                        true,
                        10,
                        cleaner,
                        work -> liveSnapshotsRemoved.compareAndSet(false, true)));
        Assertions.assertTrue(liveSnapshotsRemoved.get());
        ExecutionReceiptRecord r1Compacted =
                (ExecutionReceiptRecord)
                        groupMap.get(new ExecutionReceiptRecord.Key(runId, loc, 1));
        Assertions.assertNotNull(r1Compacted);
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.COMPACTED, r1Compacted.getPhase());
        Assertions.assertNotNull(pipeMap.get(new PipelineWorkRecord.Key(runId, 1)));

        // Simulate failover right AFTER deleting Receipt(seq=1) physically, BEFORE advancing
        // cursor!
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.DeleteResult.DELETED,
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 1),
                        ExecutionReceiptEntryProcessor.delete(
                                101L, r1Compacted.getVersion(), false, 40_000L, skewMs)));
        Assertions.assertNull(groupMap.get(new ExecutionReceiptRecord.Key(runId, loc, 1)));
        Assertions.assertEquals(
                1,
                ((PipelineWorkRecord) pipeMap.get(new PipelineWorkRecord.Key(runId, 1)))
                        .getReclaimCursor(loc));

        // New master runs reclaim with trusted clock at 40_000 (>= 30_000 + 5_000): must advance
        // past already-deleted seq=1, delete seq=2 & seq=3, confirm all 3 worker targets cleaned
        // with canFreeClaim=true, delete Group tombstone, and delete Work leaving ZERO residual
        // keys!
        boolean settled = coordinator.reclaimPipelineWorkStep(runId, 1, 40_000L, true, 10, cleaner);
        Assertions.assertTrue(settled);
        Assertions.assertEquals(6, cleanedTargets.size());
        Assertions.assertTrue(cleanedTargets.contains("1:101:worker-1:false"));
        Assertions.assertTrue(cleanedTargets.contains("2:102:worker-2:false"));
        Assertions.assertTrue(cleanedTargets.contains("3:103:worker-3:false"));
        Assertions.assertTrue(cleanedTargets.contains("1:101:worker-1:true"));
        Assertions.assertTrue(cleanedTargets.contains("2:102:worker-2:true"));
        Assertions.assertTrue(cleanedTargets.contains("3:103:worker-3:true"));
        Assertions.assertNull(groupMap.get(new ExecutionReceiptRecord.Key(runId, loc, 1)));
        Assertions.assertNull(groupMap.get(new ExecutionReceiptRecord.Key(runId, loc, 2)));
        Assertions.assertNull(groupMap.get(new ExecutionReceiptRecord.Key(runId, loc, 3)));
        Assertions.assertNull(groupMap.get(new GroupStateRecord.Key(runId, loc)));
        Assertions.assertNull(pipeMap.get(new PipelineWorkRecord.Key(runId, 1)));
    }

    @Test
    public void testRedeployHandoverInterruptionAtEveryBreakpointPreserves600Once() {
        long skewMs = 5_000L;
        for (int breakpoint = 1; breakpoint <= 4; breakpoint++) {
            String suffix = "bp_" + breakpoint;
            IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_" + suffix);
            IMap<Object, Object> groupMap = instance.getMap("test_group_" + suffix);
            IMap<Object, Object> pipeMap = instance.getMap("test_pipe_" + suffix);
            IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_" + suffix);
            MetricsArchiveCoordinator coordinator =
                    new MetricsArchiveCoordinator(
                            runMap, groupMap, pipeMap, spMap, skewMs, 512 * 1024);

            long jobId = 1500L + breakpoint;
            String runId = "run-" + suffix;
            TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);

            coordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
            coordinator.authorizePipelineDispatch(
                    runId, jobId, 1, 1L, Collections.singleton(loc), false);
            Assertions.assertTrue(
                    coordinator.authorizeAndPrepareAttempt(
                            runId, 1, loc, 1L, 1, 101L, "w1", 20_000L, 10_000L, true));
            TerminalMetricsSummary s101 =
                    buildCounterSummary("s-101-" + breakpoint, loc, 600L, MetricsQuality.COMPLETE);
            Assertions.assertEquals(
                    TaskStatusAckResponse.SampleAck.ACCEPTED,
                    groupMap.executeOnKey(
                            new ExecutionReceiptRecord.Key(runId, loc, 1),
                            ExecutionReceiptEntryProcessor.acceptSample(101L, s101)));

            // Breakpoint 1: Failover right after REGISTER_REPLACE_INTENT on Group.
            Assertions.assertEquals(
                    GroupStateEntryProcessor.Outcome.APPLIED,
                    groupMap.executeOnKey(
                            new GroupStateRecord.Key(runId, loc),
                            GroupStateEntryProcessor.registerReplaceIntent(
                                    2L, 1, 101L, 2, 102L, "w2", 25_000L)));
            if (breakpoint >= 2) {
                // Breakpoint 2: Also recorded seq=2 in Work before failover.
                pipeMap.executeOnKey(
                        new PipelineWorkRecord.Key(runId, 1),
                        PipelineWorkEntryProcessor.recordAuthorizedAttempt(
                                loc, 2, 102L, 25_000L, "w2"));
            }
            if (breakpoint >= 3) {
                // Breakpoint 3: Also sealed 101's receipt before failover.
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 1),
                        ExecutionReceiptEntryProcessor.seal(101L, null, 11_000L, "handover"));
            }
            if (breakpoint >= 4) {
                // Breakpoint 4: Also created 102's OPEN receipt (without sample) before
                // COMPLETE_REPLACE_HANDOVER!
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 2),
                        ExecutionReceiptEntryProcessor.init(102L, "w2", 25_000L, 11_500L));
            }

            // Failover + force-stop + wait window elapsed -> archive MUST preserve 600 exactly
            // once (never 0, never 1200)!
            coordinator.markJobTerminal(runId, "CANCELED", 12_000L, 1_000L, 10_000L, 60_000L, null);
            PipelineHistoryRecord history =
                    coordinator.archivePipeline(runId, 1, "CANCELED", 14_000L);
            Assertions.assertNotNull(
                    history, "History must archive after wait window at breakpoint " + breakpoint);
            Assertions.assertEquals(
                    600L,
                    decodeSinkWriteCount(history.getCompressedMetricsBlob()),
                    "600 rows must be preserved exactly once at breakpoint " + breakpoint);
        }
    }

    @Test
    public void testB2EmptyGroupReauthorizationThreeConditionGuard() {
        long skewMs = 5_000L;
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_b2_guard");
        IMap<Object, Object> groupMap = instance.getMap("test_group_b2_guard");
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_b2_guard");
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_b2_guard");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, skewMs, 512 * 1024);

        long jobId = 1002L;
        String runId = "run-b2-guard";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);

        coordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        coordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(loc), false);

        // First creation attempt recorded in Work with D=20_000, but expired past D before creating
        // Group (so Group stays empty).
        Assertions.assertFalse(
                coordinator.authorizeAndPrepareAttempt(
                        runId, 1, loc, 1L, 1, 101L, "worker-1", 20_000L, 20_001L, true));
        Assertions.assertNull(groupMap.get(new GroupStateRecord.Key(runId, loc)));

        // 1. Inside clock-skew margin (24_999 < 20_000 + 5_000) -> denied.
        Assertions.assertFalse(
                coordinator.canReauthorizeEmptyGroupAfterInitTimeout(
                        runId, 1, loc, 24_999L, true, false, true));
        // 2. Clock untrusted -> denied.
        Assertions.assertFalse(
                coordinator.canReauthorizeEmptyGroupAfterInitTimeout(
                        runId, 1, loc, 30_000L, false, false, true));
        // 3. Pending dispatch unresolved -> denied.
        Assertions.assertFalse(
                coordinator.canReauthorizeEmptyGroupAfterInitTimeout(
                        runId, 1, loc, 30_000L, true, true, true));
        // 4. Old intent not settled -> denied.
        Assertions.assertFalse(
                coordinator.canReauthorizeEmptyGroupAfterInitTimeout(
                        runId, 1, loc, 30_000L, true, false, false));

        // All 3 conditions satisfied -> allowed!
        Assertions.assertTrue(
                coordinator.canReauthorizeEmptyGroupAfterInitTimeout(
                        runId, 1, loc, 25_000L, true, false, true));

        // Once Run closes dispatch (job terminal), re-authorization is denied immediately.
        coordinator.markJobTerminal(runId, "CANCELED", 25_100L, 1_000L, 5_000L, 20_000L, null);
        Assertions.assertFalse(
                coordinator.canReauthorizeEmptyGroupAfterInitTimeout(
                        runId, 1, loc, 30_000L, true, false, true));
    }

    @Test
    public void testMultiPipelineOutOfOrderCommitBarrierWorkDeletedBeforeCommitAndHBoundary() {
        long skewMs = 5_000L;
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_mp");
        IMap<Object, Object> groupMap = instance.getMap("test_group_mp");
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_mp");
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_mp");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, skewMs, 512 * 1024);

        long jobId = 2001L;
        String runId = "run-mp-3";
        TaskGroupLocation loc1 = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupLocation loc2 = new TaskGroupLocation(jobId, 2, 1);
        TaskGroupLocation loc3 = new TaskGroupLocation(jobId, 3, 1);

        coordinator.registerRun(runId, jobId, Arrays.asList(3, 1, 2), 1L, null);
        coordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(loc1), false);
        coordinator.authorizePipelineDispatch(
                runId, jobId, 2, 1L, Collections.singleton(loc2), false);
        coordinator.authorizePipelineDispatch(
                runId, jobId, 3, 1L, Collections.singleton(loc3), false);

        coordinator.authorizeAndPrepareAttempt(
                runId, 1, loc1, 1L, 1, 11L, "w1", 20_000L, 10_000L, true);
        coordinator.authorizeAndPrepareAttempt(
                runId, 2, loc2, 1L, 1, 21L, "w2", 20_000L, 10_000L, true);
        coordinator.authorizeAndPrepareAttempt(
                runId, 3, loc3, 1L, 1, 31L, "w3", 20_000L, 10_000L, true);

        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(runId, loc1, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        11L, buildCounterSummary("s1", loc1, 100L, MetricsQuality.COMPLETE)));
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(runId, loc3, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        31L, buildCounterSummary("s3", loc3, 300L, MetricsQuality.COMPLETE)));

        // P1 and P3 finish early and publish.
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.READY,
                coordinator.archivePipeline(runId, 1, "FINISHED", 12_000L).getStatus());
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.READY,
                coordinator.archivePipeline(runId, 3, "FINISHED", 13_000L).getStatus());

        // Job turns terminal while P2 is NOT yet archived: Run MUST stay PENDING_COMMIT.
        coordinator.markJobTerminal(runId, "FINISHED", 15_000L, 2_000L, 10_000L, 35_000L, null);
        RunArchiveRecord beforeP2 = coordinator.tryPublishJobCommit(runId, 16_000L);
        Assertions.assertEquals(RunArchiveRecord.Status.PENDING_COMMIT, beforeP2.getStatus());
        Assertions.assertNull(beforeP2.getJobCommitId());

        // P2 finishes with 200 rows; all 3 Works are reclaimed BEFORE jobCommitId is written.
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(runId, loc2, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        21L, buildCounterSummary("s2", loc2, 200L, MetricsQuality.COMPLETE)));
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.READY,
                coordinator.archivePipeline(runId, 2, "FINISHED", 16_500L).getStatus());

        // A short page can still exhaust the RPC budget before the third pipeline.
        List<PipelineWorkRecord.Key> page = coordinator.listCompactedWorkKeysForSweep(30_000L, 64);
        Assertions.assertEquals(3, page.size());
        coordinator.resumeWorkSweepAfter(page.get(1));
        Assertions.assertEquals(
                Collections.singletonList(new PipelineWorkRecord.Key(runId, 3)),
                coordinator.listCompactedWorkKeysForSweep(30_000L, 64));

        MetricsArchiveCoordinator.WorkerContextCleaner alwaysOk =
                (rId, l, seq, execId, uuid, canFree) -> true;
        Assertions.assertTrue(
                coordinator.reclaimPipelineWorkStep(runId, 1, 30_000L, true, 10, alwaysOk));
        Assertions.assertTrue(
                coordinator.reclaimPipelineWorkStep(runId, 2, 30_000L, true, 10, alwaysOk));
        Assertions.assertTrue(
                coordinator.reclaimPipelineWorkStep(runId, 3, 30_000L, true, 10, alwaysOk));
        Assertions.assertNull(pipeMap.get(new PipelineWorkRecord.Key(runId, 1)));
        Assertions.assertNull(pipeMap.get(new PipelineWorkRecord.Key(runId, 2)));
        Assertions.assertNull(pipeMap.get(new PipelineWorkRecord.Key(runId, 3)));

        // New master still publishes the single deterministic jobCommitId from Run + History alone!
        RunArchiveRecord committed = coordinator.tryPublishJobCommit(runId, 31_000L);
        Assertions.assertEquals(RunArchiveRecord.Status.READY, committed.getStatus());
        Assertions.assertNotNull(committed.getJobCommitId());
        String firstCommitId = committed.getJobCommitId();
        Assertions.assertEquals(
                firstCommitId, coordinator.tryPublishJobCommit(runId, 32_000L).getJobCommitId());

        MetricsArchiveCoordinator.RunStatusView statusView =
                coordinator.queryRunStatus(jobId, runId, 33_000L);
        Assertions.assertEquals(
                MetricsArchiveCoordinator.QueryStatus.READY, statusView.getStatus());
        Assertions.assertEquals(3, statusView.getExpectedPipelineCount());

        MetricsArchiveCoordinator.HistoryPageView page1 =
                coordinator.fetchPipelineHistoryPage(
                        runId, firstCommitId, null, 2, 1024 * 1024, 33_000L);
        Assertions.assertEquals(MetricsArchiveCoordinator.QueryStatus.READY, page1.getStatus());
        Assertions.assertTrue(page1.isHasMore());
        Assertions.assertEquals(2, page1.getItems().size());
        Assertions.assertEquals(1, page1.getItems().get(0).getPipelineId());
        Assertions.assertEquals(2, page1.getItems().get(1).getPipelineId());

        MetricsArchiveCoordinator.HistoryPageView page2 =
                coordinator.fetchPipelineHistoryPage(
                        runId,
                        firstCommitId,
                        page1.getNextAfterPipelineId(),
                        2,
                        1024 * 1024,
                        34_000L);
        Assertions.assertEquals(MetricsArchiveCoordinator.QueryStatus.READY, page2.getStatus());
        Assertions.assertFalse(page2.isHasMore());
        Assertions.assertEquals(1, page2.getItems().size());
        Assertions.assertEquals(3, page2.getItems().get(0).getPipelineId());

        MetricsArchiveCoordinator.HistoryPageView afterH =
                coordinator.fetchPipelineHistoryPage(
                        runId,
                        firstCommitId,
                        page1.getNextAfterPipelineId(),
                        2,
                        1024 * 1024,
                        50_000L);
        Assertions.assertEquals(MetricsArchiveCoordinator.QueryStatus.EXPIRED, afterH.getStatus());
        Assertions.assertTrue(afterH.getItems().isEmpty());
    }

    @Test
    public void testPendingCancelNeverDispatchedVsAuthorizedMissingEvidence() {
        MetricsArchiveCoordinator coordinator = newCoordinator("pending", 5_000L, 512 * 1024);
        long jobId = 3001L;
        String runId = "run-pending";

        coordinator.registerRun(runId, jobId, Arrays.asList(1, 2), 1L, null);
        coordinator.authorizePipelineDispatch(
                runId,
                jobId,
                2,
                1L,
                new HashSet<>(Collections.singletonList(new TaskGroupLocation(jobId, 2, 1))),
                false);
        coordinator.markJobTerminal(runId, "CANCELED", 10_000L, 1_000L, 5_000L, 20_000L, null);

        PipelineHistoryRecord p1 = coordinator.archivePipeline(runId, 1, "CANCELED", 10_500L);
        PipelineHistoryRecord p2 = coordinator.archivePipeline(runId, 2, "CANCELED", 10_500L);

        Assertions.assertEquals(MetricsQuality.NOT_APPLICABLE, p1.getQuality());
        Assertions.assertEquals("NEVER_DISPATCHED", p1.getDegradationReason());

        Assertions.assertEquals(MetricsQuality.MISSING, p2.getQuality());
        Assertions.assertEquals(0, p2.getCompressedMetricsBlob().length);

        RunArchiveRecord committed = coordinator.tryPublishJobCommit(runId, 11_000L);
        Assertions.assertEquals(RunArchiveRecord.Status.READY, committed.getStatus());
        Assertions.assertNotNull(committed.getJobCommitId());
    }

    @Test
    public void testMultiPipelineSavepointBaselinesAreIsolatedAndAttachedToResumedRun() {
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_sp_mp");
        IMap<Object, Object> groupMap = instance.getMap("test_group_sp_mp");
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_sp_mp");
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_mp_only");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, 5_000L, 512 * 1024);

        long jobId = 4001L;
        String oldRunId = "run-sp-old";
        String spId = "sp-20261206-01";
        TaskGroupLocation loc1 = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupLocation loc2 = new TaskGroupLocation(jobId, 2, 1);

        coordinator.registerRun(oldRunId, jobId, Arrays.asList(1, 2), 1L, spId);
        coordinator.authorizePipelineDispatch(
                oldRunId, jobId, 1, 1L, Collections.singleton(loc1), false);
        coordinator.authorizePipelineDispatch(
                oldRunId, jobId, 2, 1L, Collections.singleton(loc2), false);
        coordinator.authorizeAndPrepareAttempt(
                oldRunId, 1, loc1, 1L, 1, 501L, "w1", 20_000L, 10_000L, true);
        coordinator.authorizeAndPrepareAttempt(
                oldRunId, 2, loc2, 1L, 1, 502L, "w2", 20_000L, 10_000L, true);
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(oldRunId, loc1, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        501L, buildCounterSummary("sp-s1", loc1, 100L, MetricsQuality.COMPLETE)));
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(oldRunId, loc2, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        502L, buildCounterSummary("sp-s2", loc2, 200L, MetricsQuality.COMPLETE)));

        // Mark both pipelines savepoint-required with concrete savepointId and archive.
        coordinator.markPipelineSavepointRequired(oldRunId, 1, spId);
        coordinator.markPipelineSavepointRequired(oldRunId, 2, spId);
        coordinator.markJobTerminal(
                oldRunId, "SAVEPOINT_DONE", 12_000L, 1_000L, 5_000L, 18_000L, spId);
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.READY,
                coordinator.archivePipeline(oldRunId, 1, "SAVEPOINT_DONE", 12_500L).getStatus());
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.READY,
                coordinator.archivePipeline(oldRunId, 2, "SAVEPOINT_DONE", 12_500L).getStatus());

        // Writing conflicting content under the same (jobId, spId, pipelineId=1) returns CONFLICT.
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.CONFLICT,
                coordinator.storeSavepointBaseline(
                        jobId,
                        oldRunId,
                        spId,
                        1,
                        new byte[] {1, 2, 3},
                        MetricsQuality.COMPLETE,
                        null,
                        12_600L,
                        999_999L));

        // Expire old run at H=30_000: old run and old history expire, yet both per-pipeline
        // savepoint baselines remain intact!
        Assertions.assertTrue(coordinator.expireRunIfNeeded(oldRunId, 30_000L));
        Assertions.assertEquals(RunArchiveRecord.Status.EXPIRED, runMap.get(oldRunId).getStatus());
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.EXPIRED,
                ((PipelineHistoryRecord) pipeMap.get(new PipelineHistoryRecord.Key(oldRunId, 1)))
                        .getStatus());

        // New run resumes from spId -> claims P1 & P2 baselines independently and attaches them!
        String newRunId = "run-sp-new";
        coordinator.registerRun(newRunId, jobId, Arrays.asList(1, 2), 1L, spId);

        MetricsArchiveCoordinator.SavepointClaimResult claim1 =
                coordinator.claimSavepointBaseline(jobId, spId, 1, newRunId, 35_000L);
        MetricsArchiveCoordinator.SavepointClaimResult claim2 =
                coordinator.claimSavepointBaseline(jobId, spId, 2, newRunId, 35_000L);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.APPLIED, claim1.getOutcome());
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.APPLIED, claim2.getOutcome());
        Assertions.assertEquals(
                100L, decodeSinkWriteCount(claim1.getRecord().getBaselineMetricsBlob()));
        Assertions.assertEquals(
                200L, decodeSinkWriteCount(claim2.getRecord().getBaselineMetricsBlob()));

        // Same run replay is idempotent; a third run is rejected.
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.ALREADY_APPLIED,
                coordinator.claimSavepointBaseline(jobId, spId, 1, newRunId, 36_000L).getOutcome());
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.ALREADY_CLAIMED_BY_OTHER,
                coordinator
                        .claimSavepointBaseline(jobId, spId, 1, "run-sp-other", 37_000L)
                        .getOutcome());

        // Attach claimed baselines to resumed run and add +10 on P1, +20 on P2 -> totals 110 & 220!
        coordinator.attachInheritedSavepointBaseline(
                newRunId, jobId, 1, 1L, Collections.singleton(loc1), claim1.getRecord());
        coordinator.attachInheritedSavepointBaseline(
                newRunId, jobId, 2, 1L, Collections.singleton(loc2), claim2.getRecord());
        coordinator.authorizePipelineDispatch(
                newRunId, jobId, 1, 1L, Collections.singleton(loc1), false);
        coordinator.authorizePipelineDispatch(
                newRunId, jobId, 2, 1L, Collections.singleton(loc2), false);
        coordinator.authorizeAndPrepareAttempt(
                newRunId, 1, loc1, 1L, 1, 601L, "w1", 50_000L, 40_000L, true);
        coordinator.authorizeAndPrepareAttempt(
                newRunId, 2, loc2, 1L, 1, 602L, "w2", 50_000L, 40_000L, true);
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(newRunId, loc1, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        601L, buildCounterSummary("new-s1", loc1, 10L, MetricsQuality.COMPLETE)));
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(newRunId, loc2, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        602L, buildCounterSummary("new-s2", loc2, 20L, MetricsQuality.COMPLETE)));

        PipelineHistoryRecord newH1 = coordinator.archivePipeline(newRunId, 1, "FINISHED", 42_000L);
        PipelineHistoryRecord newH2 = coordinator.archivePipeline(newRunId, 2, "FINISHED", 42_000L);
        Assertions.assertEquals(110L, decodeSinkWriteCount(newH1.getCompressedMetricsBlob()));
        Assertions.assertEquals(220L, decodeSinkWriteCount(newH2.getCompressedMetricsBlob()));
    }

    @Test
    public void testReclaimRequiresWorkerCleanerTracksAllMultiHopTargetsAndFreesClaims() {
        long skewMs = 5_000L;
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_cleaner");
        IMap<Object, Object> groupMap = instance.getMap("test_group_cleaner");
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_cleaner");
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_cleaner");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, skewMs, 512 * 1024);

        long jobId = 5001L;
        String runId = "run-cleaner";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);

        coordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        coordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(loc), false);
        coordinator.authorizeAndPrepareAttempt(
                runId, 1, loc, 1L, 1, 101L, "worker-A", 20_000L, 10_000L, true);
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(runId, loc, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        101L, buildCounterSummary("c1", loc, 10L, MetricsQuality.COMPLETE)));
        coordinator.replaceGroupExecutionWithHandover(
                runId, 1, loc, 2L, 1, 101L, 2, 102L, "worker-B", 22_000L, 11_000L);
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(runId, loc, 2),
                ExecutionReceiptEntryProcessor.acceptSample(
                        102L, buildCounterSummary("c2", loc, 20L, MetricsQuality.COMPLETE)));
        coordinator.replaceGroupExecutionWithHandover(
                runId, 1, loc, 3L, 2, 102L, 3, 103L, "worker-C", 24_000L, 12_000L);
        groupMap.executeOnKey(
                new ExecutionReceiptRecord.Key(runId, loc, 3),
                ExecutionReceiptEntryProcessor.acceptSample(
                        103L, buildCounterSummary("c3", loc, 30L, MetricsQuality.COMPLETE)));

        Assertions.assertNotNull(coordinator.archivePipeline(runId, 1, "FINISHED", 13_000L));

        // 1. null cleaner MUST refuse to delete Work even after D+skew!
        Assertions.assertFalse(
                coordinator.reclaimPipelineWorkStep(runId, 1, 50_000L, true, 10, null));
        Assertions.assertNotNull(pipeMap.get(new PipelineWorkRecord.Key(runId, 1)));

        // Two timeouts exhaust the RPC budget. The unattempted worker must lead the next sweep.
        List<String> order = new ArrayList<>();
        coordinator.reclaimPipelineWorkStep(
                runId,
                1,
                50_000L,
                true,
                10,
                (r, l, seq, id, member, free) -> {
                    order.add(member);
                    return order.size() <= 2 ? Boolean.FALSE : null;
                });
        Assertions.assertEquals(Arrays.asList("worker-A", "worker-B", "worker-C"), order);
        List<String> next = new ArrayList<>();
        coordinator.reclaimPipelineWorkStep(
                runId,
                1,
                50_000L,
                true,
                10,
                (r, l, seq, id, member, free) -> {
                    next.add(member);
                    return null;
                });
        Assertions.assertEquals(Collections.singletonList("worker-C"), next);

        // 2. Cleaner fails on worker-B -> A and C succeed, Work MUST remain pending retry for B!
        AtomicBoolean failWorkerB = new AtomicBoolean(true);
        Set<String> confirmed = ConcurrentHashMap.newKeySet();
        MetricsArchiveCoordinator.WorkerContextCleaner flakyCleaner =
                (rId, l, seq, execId, uuid, canFree) -> {
                    if ("worker-B".equals(uuid) && failWorkerB.get()) {
                        return false;
                    }
                    if (canFree) {
                        confirmed.add(uuid + ":" + seq);
                    }
                    return true;
                };
        Assertions.assertFalse(
                coordinator.reclaimPipelineWorkStep(runId, 1, 50_000L, true, 10, flakyCleaner));
        Assertions.assertNotNull(pipeMap.get(new PipelineWorkRecord.Key(runId, 1)));
        Assertions.assertTrue(confirmed.contains("worker-A:1"));
        Assertions.assertTrue(confirmed.contains("worker-C:3"));
        Assertions.assertFalse(confirmed.contains("worker-B:2"));

        // 3. worker-B recovers -> retry confirms B and physically deletes Work!
        failWorkerB.set(false);
        Assertions.assertTrue(
                coordinator.reclaimPipelineWorkStep(runId, 1, 51_000L, true, 10, flakyCleaner));
        Assertions.assertTrue(confirmed.contains("worker-B:2"));
        Assertions.assertNull(pipeMap.get(new PipelineWorkRecord.Key(runId, 1)));
    }

    @Test
    public void testBoundedSweepDoesNotStarvePendingWorkBehindExpiredRunsAndReclaimsExpired() {
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_starve");
        IMap<Object, Object> groupMap = instance.getMap("test_group_starve");
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_starve");
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_starve");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, 1_000L, 512 * 1024);

        long now = 100_000L;
        // Seed 80 expired runs (exceeding single-batch limit 64).
        for (int i = 0; i < 80; i++) {
            String expRunId = "run-expired-" + i;
            coordinator.registerRun(expRunId, 6000L + i, Collections.singletonList(1), 1L, null);
            coordinator.markJobTerminal(
                    expRunId, "FINISHED", 10_000L, 1_000L, 2_000L, 5_000L, null);
            coordinator.archivePipeline(expRunId, 1, "FINISHED", 10_500L);
        }
        // Seed 1 active PENDING_COMMIT run that must not starve.
        String freshRunId = "run-fresh-pending";
        coordinator.registerRun(freshRunId, 6999L, Collections.singletonList(1), 1L, null);
        coordinator.markJobTerminal(
                freshRunId, "FINISHED", now - 2_000L, 500L, 30_000L, 600_000L, null);

        // Process bounded batches of 64; expired runs mark expiredCleanupDone=true and leave the
        // candidate set so freshRunId is discovered and committed within 3 sweeps!
        boolean freshCommitted = false;
        for (int pass = 0; pass < 3; pass++) {
            List<String> candidates = coordinator.listCandidateRunIdsForSweep(now, 64);
            for (String runId : candidates) {
                RunArchiveRecord rec = runMap.get(runId);
                if (rec == null) {
                    continue;
                }
                if (rec.getEngineExpireAtMs() > 0L && now >= rec.getEngineExpireAtMs()) {
                    coordinator.expireRunIfNeeded(runId, now);
                } else if (rec.getStatus() == RunArchiveRecord.Status.PENDING_COMMIT) {
                    coordinator.archivePipeline(runId, 1, rec.getTerminalJobStatus(), now);
                    RunArchiveRecord done = coordinator.tryPublishJobCommit(runId, now);
                    if (done != null && done.getStatus() == RunArchiveRecord.Status.READY) {
                        freshCommitted = true;
                    }
                }
            }
        }
        Assertions.assertTrue(
                freshCommitted, "Fresh PENDING_COMMIT run must not starve behind 80 expired runs");
        // READY without a projection acknowledgement is still sweepable on the next master.
        Assertions.assertEquals(
                Collections.singletonList(freshRunId),
                coordinator.listCandidateRunIdsForSweep(now + 1_000L, 64));
        RunArchiveRecord pendingProjection = coordinator.getRunArchive(freshRunId);
        runMap.executeOnKey(
                freshRunId,
                RunArchiveEntryProcessor.markLegacyProjectionDone(
                        pendingProjection.getJobCommitId()));
        Assertions.assertTrue(coordinator.listCandidateRunIdsForSweep(now + 1_000L, 64).isEmpty());

        // After grace window elapses, expired runs re-enter candidate list and are physically
        // reclaimed along with their PipelineHistoryRecord blobs!
        long afterGrace = now + MetricsArchiveCoordinator.DEFAULT_EXPIRED_MARKER_GRACE_MS + 1_000L;
        for (int pass = 0; pass < 3; pass++) {
            List<String> reclaimCandidates =
                    coordinator.listCandidateRunIdsForSweep(afterGrace, 64);
            for (String runId : reclaimCandidates) {
                coordinator.reclaimExpiredRunIfReady(runId, afterGrace);
            }
        }
        for (int i = 0; i < 80; i++) {
            String expRunId = "run-expired-" + i;
            Assertions.assertNull(runMap.get(expRunId));
            Assertions.assertNull(pipeMap.get(new PipelineHistoryRecord.Key(expRunId, 1)));
        }
        Assertions.assertNotNull(runMap.get(freshRunId));
    }

    @Test
    public void rejectedAttemptDoesNotStrandLaterPredecessors() {
        MetricsArchiveCoordinator coordinator = newCoordinator("skipped-attempt", 100L, 512 * 1024);
        String run = "attempt-gap";
        TaskGroupLocation loc = new TaskGroupLocation(7502L, 1, 1);
        coordinator.registerRun(run, 7502L, Collections.singletonList(1), 1L, null);
        coordinator.authorizePipelineDispatch(run, 7502L, 1, 1L, Collections.singleton(loc), false);
        Assertions.assertTrue(
                coordinator.authorizeAndPrepareAttempt(
                        run, 1, loc, 1L, 1, 101L, "a", 15000L, 10000L, true));
        Assertions.assertTrue(
                coordinator.replaceGroupExecutionWithHandover(
                        run, 1, loc, 3L, 1, 101L, 3, 103L, "b", 16000L, 11000L));
        Assertions.assertTrue(
                coordinator.replaceGroupExecutionWithHandover(
                        run, 1, loc, 4L, 3, 103L, 4, 104L, "c", 17000L, 12000L));
        for (int pass = 0; pass < 5; pass++) {
            coordinator.reclaimPipelineWorkStep(
                    run, 1, 25000L, true, 4, (r, l, a, e, m, free) -> free);
        }
        PipelineWorkRecord remaining = coordinator.getPipelineWork(run, 1);
        Assertions.assertEquals(4, remaining.getReclaimCursor(loc));
        Assertions.assertEquals(1, remaining.getWorkerCleanTargets().size());
        Assertions.assertFalse(
                coordinator.canReauthorizeEmptyGroupAfterInitTimeout(run, 1, loc, 25000L, true));
    }

    @Test
    public void testRepeatedRedeploymentsImmediatelyCompactPredecessorReceiptBodies() {
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_compact");
        IMap<Object, Object> groupMap = instance.getMap("test_group_compact");
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_compact");
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_compact");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, 5_000L, 512 * 1024);

        long jobId = 7501L;
        String runId = "run-cdc-long";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);

        coordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        coordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(loc), false);

        int hops = 20;
        long baseNow = 10_000L;
        TerminalMetricsSummary firstSample =
                buildCounterSummary("cdc-s-1", loc, 10L, MetricsQuality.COMPLETE);
        Assertions.assertTrue(
                coordinator.authorizeAndPrepareAttempt(
                        runId, 1, loc, 1L, 1, 1001L, "w-1", baseNow + 60_000L, baseNow, true));
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.ACCEPTED,
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 1),
                        ExecutionReceiptEntryProcessor.acceptSample(1001L, firstSample)));

        for (int seq = 2; seq <= hops + 1; seq++) {
            long prevExecId = 1000L + seq - 1;
            long nextExecId = 1000L + seq;
            long now = baseNow + seq * 1_000L;
            Assertions.assertTrue(
                    coordinator.replaceGroupExecutionWithHandover(
                            runId,
                            1,
                            loc,
                            seq,
                            seq - 1,
                            prevExecId,
                            seq,
                            nextExecId,
                            "w-" + seq,
                            now + 60_000L,
                            now));
            // Predecessor receipt body MUST be compacted immediately right after handover!
            ExecutionReceiptRecord prevReceipt =
                    (ExecutionReceiptRecord)
                            groupMap.get(new ExecutionReceiptRecord.Key(runId, loc, seq - 1));
            Assertions.assertNotNull(prevReceipt);
            Assertions.assertEquals(
                    ExecutionReceiptRecord.Phase.COMPACTED,
                    prevReceipt.getPhase(),
                    "Predecessor seq=" + (seq - 1) + " must be compacted immediately");
            Assertions.assertNull(prevReceipt.getTerminalSummary());
            Assertions.assertNull(prevReceipt.getDecidedSummary());

            TerminalMetricsSummary sample =
                    buildCounterSummary("cdc-s-" + seq, loc, 10L, MetricsQuality.COMPLETE);
            Assertions.assertEquals(
                    TaskStatusAckResponse.SampleAck.ACCEPTED,
                    groupMap.executeOnKey(
                            new ExecutionReceiptRecord.Key(runId, loc, seq),
                            ExecutionReceiptEntryProcessor.acceptSample(nextExecId, sample)));
        }

        // Replaying the very first sample against compacted receipt 1 still returns
        // ALREADY_RECORDED.
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.ALREADY_RECORDED,
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 1),
                        ExecutionReceiptEntryProcessor.acceptSample(1001L, firstSample)));

        // Keep running past D+skew. Only the current execution and its cleanup target may remain.
        long safe = baseNow + 120_000L;
        Assertions.assertTrue(
                coordinator
                        .listCompactedWorkKeysForSweep(safe, 32)
                        .contains(new PipelineWorkRecord.Key(runId, 1)));
        for (int pass = 0; pass < hops; pass++) {
            coordinator.reclaimPipelineWorkStep(
                    runId,
                    1,
                    safe,
                    true,
                    4,
                    (run, location, attempt, execution, member, free) -> free && attempt <= hops);
        }
        PipelineWorkRecord work = coordinator.getPipelineWork(runId, 1);
        Assertions.assertEquals(hops + 1, work.getReclaimCursor(loc));
        Assertions.assertEquals(1, work.getWorkerCleanTargets().size());
        Assertions.assertTrue(work.getWorkerCleanedTargets().isEmpty());
        Assertions.assertNull(groupMap.get(new ExecutionReceiptRecord.Key(runId, loc, 1)));
        Assertions.assertNotNull(
                groupMap.get(new ExecutionReceiptRecord.Key(runId, loc, hops + 1)));
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.STALE_EXECUTION,
                groupMap.executeOnKey(
                        new ExecutionReceiptRecord.Key(runId, loc, 1),
                        ExecutionReceiptEntryProcessor.acceptSample(1001L, firstSample)));
        // Final archive totals (hops + 1) * 10 = 210 exactly.
        PipelineHistoryRecord history =
                coordinator.archivePipeline(runId, 1, "FINISHED", baseNow + 30_000L);
        Assertions.assertNotNull(history);
        Assertions.assertEquals(210L, decodeSinkWriteCount(history.getCompressedMetricsBlob()));
    }

    /**
     * Pauses after planning, commits a handover on a separate thread, then reads the old receipt.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testArchiveRetriesWhenHandoverCompactsSelectedReceipt() throws Exception {
        IMap<String, RunArchiveRecord> runs = instance.getMap("race_runs");
        IMap<Object, Object> groups = instance.getMap("race_groups");
        IMap<Object, Object> pipelines = instance.getMap("race_pipelines");
        IMap<String, SavepointBaselineRecord> savepoints = instance.getMap("race_savepoints");
        String runId = "handover-race";
        TaskGroupLocation location = new TaskGroupLocation(7201L, 1, 1);
        ExecutionReceiptRecord.Key first = new ExecutionReceiptRecord.Key(runId, location, 1);
        MetricsArchiveCoordinator writer =
                new MetricsArchiveCoordinator(runs, groups, pipelines, savepoints);
        writer.registerRun(runId, 7201L, Collections.singletonList(1), 1L, null);
        writer.authorizePipelineDispatch(
                runId, 7201L, 1, 1L, Collections.singleton(location), false);
        Assertions.assertTrue(
                writer.authorizeAndPrepareAttempt(
                        runId, 1, location, 1L, 1, 101L, "old", 20_000L, 10_000L, true));
        groups.executeOnKey(
                first,
                ExecutionReceiptEntryProcessor.acceptSample(
                        101L,
                        buildCounterSummary("first", location, 600L, MetricsQuality.COMPLETE)));

        CountDownLatch selected = new CountDownLatch(1);
        CountDownLatch replaced = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        IMap<Object, Object> intercepted =
                Mockito.mock(IMap.class, AdditionalAnswers.delegatesTo(groups));
        Mockito.doAnswer(
                        invocation -> {
                            if (reads.incrementAndGet() == 2) {
                                selected.countDown();
                                Assertions.assertTrue(replaced.await(10, TimeUnit.SECONDS));
                            }
                            return groups.get(first);
                        })
                .when(intercepted)
                .get(first);

        MetricsArchiveCoordinator reader =
                new MetricsArchiveCoordinator(runs, intercepted, pipelines, savepoints);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<PipelineHistoryRecord> stale =
                    executor.submit(() -> reader.archivePipeline(runId, 1, "FINISHED", 15_000L));
            Assertions.assertTrue(selected.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(
                    writer.replaceGroupExecutionWithHandover(
                            runId, 1, location, 2L, 1, 101L, 2, 102L, "new", 25_000L, 12_000L));
            groups.executeOnKey(
                    new ExecutionReceiptRecord.Key(runId, location, 2),
                    ExecutionReceiptEntryProcessor.acceptSample(
                            102L,
                            buildCounterSummary("second", location, 30L, MetricsQuality.COMPLETE)));
            replaced.countDown();
            Assertions.assertNull(stale.get(10, TimeUnit.SECONDS));
            PipelineHistoryRecord result = writer.archivePipeline(runId, 1, "FINISHED", 15_000L);
            Assertions.assertNotNull(result);
            Assertions.assertEquals(
                    630L,
                    MetricsArchiveCoordinator.toJobMetrics(result).get(MetricNames.SINK_WRITE_COUNT)
                            .stream()
                            .mapToLong(m -> ((Number) m.value()).longValue())
                            .sum());
        } finally {
            replaced.countDown();
            executor.shutdownNow();
        }
    }

    /** The ordinary history may expire while a Savepoint still needs its confirmed metrics. */
    @Test
    public void testExpiryFinishesPendingSavepointWorkWithoutPublishingHistory() {
        IMap<String, RunArchiveRecord> runs = instance.getMap("expire_pending_runs");
        IMap<Object, Object> groups = instance.getMap("expire_pending_groups");
        IMap<Object, Object> pipelines = instance.getMap("expire_pending_pipelines");
        IMap<String, SavepointBaselineRecord> savepoints =
                instance.getMap("expire_pending_savepoints");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(
                        runs, groups, pipelines, savepoints, 100L, 512 * 1024);
        String runId = "expire-pending";
        TaskGroupLocation location = new TaskGroupLocation(7202L, 1, 1);
        coordinator.registerRun(runId, 7202L, Collections.singletonList(1), 1L, null);
        coordinator.authorizePipelineDispatch(
                runId, 7202L, 1, 1L, Collections.singleton(location), true);
        Assertions.assertTrue(
                coordinator.authorizeAndPrepareAttempt(
                        runId, 1, location, 1L, 1, 101L, "worker", 20_000L, 10_000L, true));
        coordinator.markPipelineSavepointRequired(runId, 1, "sp-18");
        groups.executeOnKey(
                new ExecutionReceiptRecord.Key(runId, location, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        101L,
                        buildCounterSummary("saved", location, 600L, MetricsQuality.COMPLETE)));
        coordinator.markJobTerminal(
                runId, "SAVEPOINT_DONE", 12_000L, 100L, 1_000L, 2_000L, "sp-18");
        Assertions.assertTrue(coordinator.expireRunIfNeeded(runId, 30_000L));
        Assertions.assertEquals(
                MetricsArchiveCoordinator.QueryStatus.EXPIRED,
                coordinator.queryRunStatus(7202L, runId, 30_000L).getStatus());
        Assertions.assertTrue(coordinator.getPipelineWork(runId, 1).isSavepointHandoverDone());
        Assertions.assertNotNull(
                coordinator
                        .claimSavepointBaseline(7202L, "sp-18", 1, "resumed", 30_000L)
                        .getRecord());
        Assertions.assertTrue(
                coordinator.reclaimPipelineWorkStep(
                        runId,
                        1,
                        30_000L,
                        true,
                        10,
                        (r, l, seq, execution, member, eligible) -> eligible));
        Assertions.assertNull(coordinator.getPipelineWork(runId, 1));
    }

    /** A transient metadata read failure leaves a disposal obligation for the next sweep. */
    @Test
    public void testSavepointDisposalIsReplayedAfterStorageFailure() throws Exception {
        MetricsArchiveCoordinator coordinator = newCoordinator("disposal-retry", 100, 512 * 1024);
        coordinator.storeSavepointBaseline(
                7203L,
                "source",
                "sp-19",
                1,
                new byte[0],
                MetricsQuality.NOT_APPLICABLE,
                null,
                1000L,
                0L);
        coordinator.requestSavepointBaselineDisposal(
                7203L, 1, Collections.singleton("19"), "shared");
        CheckpointStorage storage = Mockito.mock(CheckpointStorage.class);
        Mockito.when(storage.mayContainCheckpoint("7203", "1", "19"))
                .thenThrow(new CheckpointStorageException("temporary outage"))
                .thenReturn(false);
        coordinator.reclaimDisposedSavepointBaselines("other", storage, 1);
        Mockito.verifyNoInteractions(storage);
        coordinator.reclaimDisposedSavepointBaselines("shared", storage, 8);
        coordinator.reclaimDisposedSavepointBaselines("shared", storage, 8);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.ABSENT,
                coordinator
                        .claimSavepointBaseline(7203L, "sp-19", 1, "recovery", 2000L)
                        .getOutcome());
    }

    /** Checkpoint deletion may get ahead of the source's late-sample archive publication. */
    @Test
    public void testDisposalMarkerSurvivesMissingSourceBaseline() throws Exception {
        MetricsArchiveCoordinator coordinator =
                newCoordinator("dispose-before-publish", 100L, 512 * 1024);
        long jobId = 7204L;
        String runId = "dispose-before-publish";
        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1);
        coordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        coordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(location), true);
        coordinator.markPipelineSavepointRequired(runId, 1, "sp-20", "shared");
        Assertions.assertTrue(
                coordinator.authorizeAndPrepareAttempt(
                        runId, 1, location, 1L, 1, 101L, "worker", 20_000L, 10_000L, true));
        coordinator.requestSavepointBaselineDisposal(jobId, null, null, "shared");
        CheckpointStorage storage = Mockito.mock(CheckpointStorage.class);
        Mockito.when(storage.mayContainCheckpoint("7204", "1", "20")).thenReturn(false);
        coordinator.reclaimDisposedSavepointBaselines("shared", storage, 8);
        Mockito.verifyNoInteractions(storage);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.ABSENT,
                coordinator
                        .claimSavepointBaseline(jobId, "sp-20", 1, "recovery", 20_000L)
                        .getOutcome());
        coordinator.markJobTerminal(runId, "CANCELED", 15_000L, 500L, 1_000L, 2_000L, "sp-20");
        Assertions.assertTrue(coordinator.expireRunIfNeeded(runId, 30_000L));
        coordinator.reclaimDisposedSavepointBaselines("shared", storage, 8);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.ABSENT,
                coordinator
                        .claimSavepointBaseline(jobId, "sp-20", 1, "recovery", 30_000L)
                        .getOutcome());
    }

    @Test
    public void failedResumeReleasesOnlyClaimsWithoutDispatch() {
        MetricsArchiveCoordinator coordinator = newCoordinator("claim-failure", 100, 512 * 1024);
        for (int pid = 1; pid <= 2; pid++) {
            String run = "failed-" + pid;
            coordinator.storeSavepointBaseline(
                    7210L,
                    "source",
                    "sp-45",
                    pid,
                    new byte[0],
                    MetricsQuality.NOT_APPLICABLE,
                    null,
                    1000L,
                    0L);
            coordinator.registerRun(run, 7210L, Collections.singletonList(pid), 1L, null);
            Assertions.assertEquals(
                    SavepointBaselineEntryProcessor.Outcome.APPLIED,
                    coordinator
                            .claimSavepointBaseline(7210L, "sp-45", pid, run, 1100L)
                            .getOutcome());
            if (pid == 2) {
                coordinator.authorizePipelineDispatch(
                        run,
                        7210L,
                        pid,
                        1L,
                        Collections.singleton(new TaskGroupLocation(7210L, pid, 1)),
                        false);
            }
            coordinator.markJobTerminal(run, "FAILED", 1200L, 100L, 500L, 1000L, null);
            Assertions.assertEquals(
                    pid == 1
                            ? SavepointBaselineEntryProcessor.Outcome.APPLIED
                            : SavepointBaselineEntryProcessor.Outcome.ALREADY_CLAIMED_BY_OTHER,
                    coordinator
                            .claimSavepointBaseline(7210L, "sp-45", pid, "next", 1300L)
                            .getOutcome());
        }
    }

    @Test
    public void anotherLocalMasterCannotDisposeAnExistingSavepoint() throws Exception {
        MetricsArchiveCoordinator coordinator = newCoordinator("local-authority", 100, 512 * 1024);
        coordinator.storeSavepointBaseline(
                7211L,
                "source",
                "sp-22",
                1,
                new byte[0],
                MetricsQuality.NOT_APPLICABLE,
                null,
                1000L,
                0L);
        coordinator.requestSavepointBaselineDisposal(
                7211L, 1, Collections.singleton("22"), "nodeA");
        // An interrupted registration may also leave a baseline without a local owner.
        coordinator.storeSavepointBaseline(
                7211L,
                "unmarked",
                "sp-23",
                1,
                new byte[0],
                MetricsQuality.NOT_APPLICABLE,
                null,
                1000L,
                0L);
        coordinator.requestSavepointBaselineDisposal(7211L, null, null, "nodeB");
        CheckpointStorage storage = Mockito.mock(CheckpointStorage.class);
        coordinator.reclaimDisposedSavepointBaselines("nodeB", storage, 8);
        Mockito.verifyNoInteractions(storage);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.APPLIED,
                coordinator.claimSavepointBaseline(7211L, "sp-23", 1, "live", 2000L).getOutcome());
        Mockito.when(storage.mayContainCheckpoint("7211", "1", "22")).thenReturn(true, false);
        coordinator.reclaimDisposedSavepointBaselines("nodeA", storage, 8);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.APPLIED,
                coordinator.claimSavepointBaseline(7211L, "sp-22", 1, "live", 2000L).getOutcome());
        coordinator.reclaimDisposedSavepointBaselines("nodeA", storage, 8);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.ALREADY_APPLIED,
                coordinator.claimSavepointBaseline(7211L, "sp-22", 1, "live", 2100L).getOutcome());
    }

    /** Canceling a pending resume cannot consume a Savepoint it never used for dispatch. */
    @Test
    public void testCanceledPendingRunDoesNotConsumeSavepointBaseline() {
        MetricsArchiveCoordinator coordinator = newCoordinator("claim-cancel", 100, 512 * 1024);
        coordinator.storeSavepointBaseline(
                7205L,
                "source",
                "sp-21",
                1,
                new byte[0],
                MetricsQuality.NOT_APPLICABLE,
                null,
                1000L,
                0L);
        coordinator.registerRun("canceled-pending", 7205L, Collections.singletonList(1), 1L, null);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.APPLIED,
                coordinator
                        .claimSavepointBaseline(7205L, "sp-21", 1, "canceled-pending", 1100L)
                        .getOutcome());
        coordinator.markJobTerminal("canceled-pending", "CANCELED", 1200L, 100L, 500L, 1000L, null);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.APPLIED,
                coordinator
                        .claimSavepointBaseline(7205L, "sp-21", 1, "resumed", 1300L)
                        .getOutcome());
    }

    /**
     * An expired run still owns the terminal checkpoint deletion retry until it is acknowledged.
     */
    @Test
    public void testExpiredRunRetainsPendingCheckpointDeletion() {
        IMap<String, RunArchiveRecord> runs = instance.getMap("disposal_retry_run_expiry");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(
                        runs,
                        instance.getMap("disposal_retry_group_expiry"),
                        instance.getMap("disposal_retry_pipeline_expiry"),
                        instance.getMap("disposal_retry_savepoint_expiry"),
                        100L,
                        512 * 1024);
        String runId = "disposal-retry-run";
        coordinator.registerRun(runId, 7206L, Collections.singletonList(1), 1L, null);
        coordinator.markJobTerminal(runId, "FINISHED", 1000L, 100L, 500L, 1000L, null);
        runs.executeOnKey(runId, RunArchiveEntryProcessor.setCheckpointDisposal("shared"));
        Assertions.assertTrue(coordinator.expireRunIfNeeded(runId, 3000L));
        long afterGrace = 4000L + MetricsArchiveCoordinator.DEFAULT_EXPIRED_MARKER_GRACE_MS;
        Assertions.assertFalse(coordinator.reclaimExpiredRunIfReady(runId, afterGrace));
        Assertions.assertTrue(
                coordinator.listCandidateRunIdsForSweep(afterGrace, 8).contains(runId));
        runs.executeOnKey(runId, RunArchiveEntryProcessor.setCheckpointDisposal(null));
        Assertions.assertTrue(coordinator.reclaimExpiredRunIfReady(runId, afterGrace));
    }

    private static TerminalMetricsSummary buildCounterSummary(
            String sampleId, TaskGroupLocation loc, long count, MetricsQuality quality) {
        MetricDescriptor descriptor =
                DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER
                        .get()
                        .withTag(MetricTags.JOB_ID, String.valueOf(loc.getJobId()))
                        .withTag(MetricTags.PIPELINE_ID, String.valueOf(loc.getPipelineId()))
                        .withTag(MetricTags.TASK_GROUP_ID, String.valueOf(loc.getTaskGroupId()))
                        .withMetric(MetricNames.SINK_WRITE_COUNT)
                        .withUnit(ProbeUnit.COUNT);
        MetricsCompressor compressor = new MetricsCompressor();
        compressor.addLong(descriptor, count);
        byte[] blob = compressor.getBlobAndReset();
        String fp =
                TerminalMetricsSnapshotBuilder.computeFingerprint(
                        sampleId, quality, null, false, 0, blob);
        return new TerminalMetricsSummary(
                TerminalMetricsSummary.CURRENT_SCHEMA_VERSION,
                sampleId,
                fp,
                1_000L,
                1L,
                quality,
                null,
                false,
                0,
                blob);
    }

    private static long decodeSinkWriteCount(byte[] blob) {
        Map<String, Long> totals = new HashMap<>();
        if (blob != null && blob.length > 0) {
            MetricsCompressor.extractMetrics(
                    blob,
                    new MetricConsumer() {
                        @Override
                        public void consumeLong(MetricDescriptor descriptor, long value) {
                            totals.merge(descriptor.metric(), value, Long::sum);
                        }

                        @Override
                        public void consumeDouble(MetricDescriptor descriptor, double value) {}
                    });
        }
        return totals.getOrDefault(MetricNames.SINK_WRITE_COUNT, -1L);
    }
}
