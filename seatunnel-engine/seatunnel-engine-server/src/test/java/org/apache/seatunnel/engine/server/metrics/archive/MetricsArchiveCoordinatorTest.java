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
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.metrics.MetricConsumer;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.DefaultMetricDescriptorSupplier;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.map.IMap;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * End-to-end tests covering multi-hop 101->102->103 receipt reclamation and failover between delete
 * and cursor advance, compacted Work holding Group tombstone cleanup until maxD + skew without
 * blocking job commit, empty-group re-authorization guard after deadline D timeout, single-pipeline
 * and multi-pipeline out-of-order archival + commit barrier + retention-crossing pagination,
 * never-dispatched vs missing evidence, and independent Savepoint baseline one-time inheritance.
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

        // Commercial single-pipeline manifest [1].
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
                TaskStatusSampleAck.ACCEPTED,
                groupMap.executeOnKey(
                        new ExecutionReceiptKey(runId, loc, 1),
                        new AcceptTerminalSampleEntryProcessor(101L, s101)));

        // Attempt 1 -> 2 (executionId=102, D=25_000): handover 600, attempt 2 reports 30 rows
        // (PARTIAL backup-style).
        Assertions.assertTrue(
                coordinator.replaceGroupExecutionWithHandover(
                        runId, 1, loc, 2L, 1, 101L, 2, 102L, "worker-2", 25_000L, 12_000L));
        // Replaying the same replacement handover after simulated mid-flight failover is
        // idempotent and MUST NOT double-count 600.
        Assertions.assertTrue(
                coordinator.replaceGroupExecutionWithHandover(
                        runId, 1, loc, 2L, 1, 101L, 2, 102L, "worker-2", 25_000L, 12_500L));

        TerminalMetricsSummary s102 =
                buildCounterSummary("s-102", loc, 30L, MetricsQuality.COMPLETE);
        Assertions.assertEquals(
                TaskStatusSampleAck.ACCEPTED,
                groupMap.executeOnKey(
                        new ExecutionReceiptKey(runId, loc, 2),
                        new AcceptTerminalSampleEntryProcessor(102L, s102)));

        // Attempt 2 -> 3 (executionId=103, D=30_000): handover 630, attempt 3 reports 7 rows ->
        // total 637.
        Assertions.assertTrue(
                coordinator.replaceGroupExecutionWithHandover(
                        runId, 1, loc, 3L, 2, 102L, 3, 103L, "worker-3", 30_000L, 15_000L));
        TerminalMetricsSummary s103 =
                buildCounterSummary("s-103", loc, 7L, MetricsQuality.COMPLETE);
        Assertions.assertEquals(
                TaskStatusSampleAck.ACCEPTED,
                groupMap.executeOnKey(
                        new ExecutionReceiptKey(runId, loc, 3),
                        new AcceptTerminalSampleEntryProcessor(103L, s103)));

        // Archive pipeline 1 and verify accumulated total = 600 + 30 + 7 = 637 (no double count).
        PipelineHistoryRecord history = coordinator.archivePipeline(runId, 1, "FINISHED", 18_000L);
        Assertions.assertNotNull(history);
        Assertions.assertEquals(PipelineHistoryRecord.Status.READY, history.getStatus());
        Assertions.assertEquals(MetricsQuality.COMPLETE, history.getQuality());
        Assertions.assertEquals(637L, decodeSinkWriteCount(history.getCompressedMetricsBlob()));

        // Work must now be CLEANUP_COMPACTED with N=3, cursor=1, maxD=30_000; Group must be
        // CLOSED_TOMBSTONE.
        PipelineWorkRecord workAfterArchive =
                (PipelineWorkRecord) pipeMap.get(new PipelineWorkKey(runId, 1));
        Assertions.assertEquals(
                PipelineWorkRecord.Stage.CLEANUP_COMPACTED, workAfterArchive.getStage());
        Assertions.assertEquals(3, workAfterArchive.getMaxAttemptSeq(loc));
        Assertions.assertEquals(1, workAfterArchive.getReclaimCursor(loc));
        GroupStateRecord groupTombstone =
                (GroupStateRecord) groupMap.get(new GroupStateKey(runId, loc));
        Assertions.assertEquals(GroupStateRecord.Phase.CLOSED_TOMBSTONE, groupTombstone.getPhase());

        AtomicInteger workerCleanCalls = new AtomicInteger(0);
        MetricsArchiveCoordinator.WorkerContextCleaner cleaner =
                (rId, l, uuid) -> {
                    workerCleanCalls.incrementAndGet();
                    return true;
                };

        // Before D + skew (at 24_999 < 20_000 + 5_000): physical deletion denied, Receipt 1
        // compacted, Work kept, worker context cleaned once.
        Assertions.assertFalse(
                coordinator.reclaimPipelineWorkStep(runId, 1, 24_999L, true, 10, cleaner));
        ExecutionReceiptRecord r1Compacted =
                (ExecutionReceiptRecord) groupMap.get(new ExecutionReceiptKey(runId, loc, 1));
        Assertions.assertNotNull(r1Compacted);
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.COMPACTED, r1Compacted.getPhase());
        Assertions.assertNotNull(pipeMap.get(new PipelineWorkKey(runId, 1)));

        // Simulate failover right AFTER deleting Receipt(seq=1) physically, BEFORE advancing
        // cursor!
        Assertions.assertEquals(
                DeleteExecutionReceiptEntryProcessor.Result.DELETED,
                groupMap.executeOnKey(
                        new ExecutionReceiptKey(runId, loc, 1),
                        new DeleteExecutionReceiptEntryProcessor(
                                101L, r1Compacted.getVersion(), false, 40_000L, skewMs)));
        Assertions.assertNull(groupMap.get(new ExecutionReceiptKey(runId, loc, 1)));
        // Cursor is still 1 before new master takes over.
        Assertions.assertEquals(
                1,
                ((PipelineWorkRecord) pipeMap.get(new PipelineWorkKey(runId, 1)))
                        .getReclaimCursor(loc));

        // New master runs reclaim with trusted clock at 40_000 (>= 30_000 + 5_000): must advance
        // past already-deleted seq=1, delete seq=2 & seq=3, delete Group tombstone, and delete
        // Work leaving ZERO residual keys without re-invoking already-settled worker cleanup!
        boolean settled = coordinator.reclaimPipelineWorkStep(runId, 1, 40_000L, true, 10, cleaner);
        Assertions.assertTrue(settled);
        Assertions.assertEquals(1, workerCleanCalls.get());
        Assertions.assertNull(groupMap.get(new ExecutionReceiptKey(runId, loc, 1)));
        Assertions.assertNull(groupMap.get(new ExecutionReceiptKey(runId, loc, 2)));
        Assertions.assertNull(groupMap.get(new ExecutionReceiptKey(runId, loc, 3)));
        Assertions.assertNull(groupMap.get(new GroupStateKey(runId, loc)));
        Assertions.assertNull(pipeMap.get(new PipelineWorkKey(runId, 1)));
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
        Assertions.assertNull(groupMap.get(new GroupStateKey(runId, loc)));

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

        // WT 3-pipeline manifest [1, 2, 3].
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
                new ExecutionReceiptKey(runId, loc1, 1),
                new AcceptTerminalSampleEntryProcessor(
                        11L, buildCounterSummary("s1", loc1, 100L, MetricsQuality.COMPLETE)));
        groupMap.executeOnKey(
                new ExecutionReceiptKey(runId, loc3, 1),
                new AcceptTerminalSampleEntryProcessor(
                        31L, buildCounterSummary("s3", loc3, 300L, MetricsQuality.COMPLETE)));

        // P1 and P3 finish early and publish; P1's compacted Work is still waiting for D+skew.
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.READY,
                coordinator.archivePipeline(runId, 1, "FINISHED", 12_000L).getStatus());
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.READY,
                coordinator.archivePipeline(runId, 3, "FINISHED", 13_000L).getStatus());

        // Job turns terminal (T=15_000, B=17_000, W=25_000, H=50_000) while P2 is NOT yet archived:
        // Run MUST stay PENDING_COMMIT (never partial job commit).
        coordinator.markJobTerminal(runId, "FINISHED", 15_000L, 2_000L, 10_000L, 35_000L, null);
        RunArchiveRecord beforeP2 = coordinator.tryPublishJobCommit(runId, 16_000L);
        Assertions.assertEquals(RunArchiveRecord.Status.PENDING_COMMIT, beforeP2.getStatus());
        Assertions.assertNull(beforeP2.getJobCommitId());

        // P2 finishes with 200 rows; P1/P2/P3 Works are ALL deleted BEFORE jobCommitId is written
        // (simulating failover between last Work delete and jobCommitId write!).
        groupMap.executeOnKey(
                new ExecutionReceiptKey(runId, loc2, 1),
                new AcceptTerminalSampleEntryProcessor(
                        21L, buildCounterSummary("s2", loc2, 200L, MetricsQuality.COMPLETE)));
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.READY,
                coordinator.archivePipeline(runId, 2, "FINISHED", 16_500L).getStatus());

        // Reclaim all 3 Works at 30_000 (> 20_000 + 5_000, < H=50_000): all 3 Works deleted.
        Assertions.assertTrue(
                coordinator.reclaimPipelineWorkStep(runId, 1, 30_000L, true, 10, null));
        Assertions.assertTrue(
                coordinator.reclaimPipelineWorkStep(runId, 2, 30_000L, true, 10, null));
        Assertions.assertTrue(
                coordinator.reclaimPipelineWorkStep(runId, 3, 30_000L, true, 10, null));
        Assertions.assertNull(pipeMap.get(new PipelineWorkKey(runId, 1)));
        Assertions.assertNull(pipeMap.get(new PipelineWorkKey(runId, 2)));
        Assertions.assertNull(pipeMap.get(new PipelineWorkKey(runId, 3)));

        // New master still publishes the single deterministic jobCommitId from Run + History alone!
        RunArchiveRecord committed = coordinator.tryPublishJobCommit(runId, 31_000L);
        Assertions.assertEquals(RunArchiveRecord.Status.READY, committed.getStatus());
        Assertions.assertNotNull(committed.getJobCommitId());
        String firstCommitId = committed.getJobCommitId();
        // Idempotent replay produces identical jobCommitId.
        Assertions.assertEquals(
                firstCommitId, coordinator.tryPublishJobCommit(runId, 32_000L).getJobCommitId());

        // Cursor-paginated read (maxItems=2) returns [P1, P2] then [P3] in ascending pipelineId
        // order.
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
        Assertions.assertEquals(Integer.valueOf(2), page1.getNextAfterPipelineId());

        // Reading page 2 BEFORE H succeeds with [P3].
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

        // Crossing H (50_000) mid-pagination returns EXPIRED with empty items (no half page).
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

        // 2 pipelines: P1 never authorized (pending cancel / resource rejection), P2 authorized
        // without Work/samples.
        coordinator.registerRun(runId, jobId, Arrays.asList(1, 2), 1L, null);
        // Authorize P2 only on Run (simulating crash/loss before Work evidence) by direct Run
        // authorization without creating groups.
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

        // P2 was authorized but never produced a receipt: must be MISSING, never fabricated 0!
        Assertions.assertEquals(MetricsQuality.MISSING, p2.getQuality());
        Assertions.assertEquals(0, p2.getCompressedMetricsBlob().length);

        RunArchiveRecord committed = coordinator.tryPublishJobCommit(runId, 11_000L);
        Assertions.assertEquals(RunArchiveRecord.Status.READY, committed.getStatus());
        Assertions.assertNotNull(committed.getJobCommitId());
    }

    @Test
    public void testSavepointBaselineSurvivesRunExpirationAndEnforcesOneTimeInheritance() {
        IMap<String, RunArchiveRecord> runMap = instance.getMap("test_run_sp");
        IMap<Object, Object> groupMap = instance.getMap("test_group_sp");
        IMap<Object, Object> pipeMap = instance.getMap("test_pipe_sp");
        IMap<String, SavepointBaselineRecord> spMap = instance.getMap("test_sp_only");
        MetricsArchiveCoordinator coordinator =
                new MetricsArchiveCoordinator(runMap, groupMap, pipeMap, spMap, 5_000L, 512 * 1024);

        long jobId = 4001L;
        String oldRunId = "run-sp-old";
        String spId = "sp-20261206-01";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);

        coordinator.registerRun(oldRunId, jobId, Collections.singletonList(1), 1L, spId);
        coordinator.authorizePipelineDispatch(
                oldRunId, jobId, 1, 1L, Collections.singleton(loc), true);
        coordinator.authorizeAndPrepareAttempt(
                oldRunId, 1, loc, 1L, 1, 501L, "w1", 20_000L, 10_000L, true);
        groupMap.executeOnKey(
                new ExecutionReceiptKey(oldRunId, loc, 1),
                new AcceptTerminalSampleEntryProcessor(
                        501L, buildCounterSummary("sp-s1", loc, 777L, MetricsQuality.COMPLETE)));

        coordinator.markJobTerminal(
                oldRunId, "SAVEPOINT_DONE", 12_000L, 1_000L, 5_000L, 18_000L, spId);
        PipelineHistoryRecord oldHistory =
                coordinator.archivePipeline(oldRunId, 1, "SAVEPOINT_DONE", 12_500L);
        Assertions.assertEquals(PipelineHistoryRecord.Status.READY, oldHistory.getStatus());

        // Expire old run at H=30_000: old run and old history expire, yet Savepoint baseline
        // remains intact!
        Assertions.assertTrue(coordinator.expireRunIfNeeded(oldRunId, 30_000L));
        Assertions.assertEquals(RunArchiveRecord.Status.EXPIRED, runMap.get(oldRunId).getStatus());
        Assertions.assertEquals(
                PipelineHistoryRecord.Status.EXPIRED,
                ((PipelineHistoryRecord) pipeMap.get(new PipelineHistoryKey(oldRunId, 1)))
                        .getStatus());

        // New run resumes from spId -> claims baseline once; same run replay is idempotent;
        // another run is rejected.
        String newRunId = "run-sp-new";
        MetricsArchiveCoordinator.SavepointClaimResult claim1 =
                coordinator.claimSavepointBaseline(jobId, spId, newRunId, 35_000L);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.APPLIED, claim1.getOutcome());
        Assertions.assertNotNull(claim1.getRecord());
        Assertions.assertEquals(
                777L, decodeSinkWriteCount(claim1.getRecord().getBaselineMetricsBlob()));

        MetricsArchiveCoordinator.SavepointClaimResult replay =
                coordinator.claimSavepointBaseline(jobId, spId, newRunId, 36_000L);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.ALREADY_APPLIED, replay.getOutcome());

        MetricsArchiveCoordinator.SavepointClaimResult thirdRun =
                coordinator.claimSavepointBaseline(jobId, spId, "run-sp-other", 37_000L);
        Assertions.assertEquals(
                SavepointBaselineEntryProcessor.Outcome.ALREADY_CLAIMED_BY_OTHER,
                thirdRun.getOutcome());
        Assertions.assertNull(thirdRun.getRecord());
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
