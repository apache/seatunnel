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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;

import com.hazelcast.internal.metrics.MetricConsumer;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Single coordinator-side engine orchestrating run manifests, group state transitions, 101-to-102
 * predecessor handover, per-pipeline bounded history publication, B-1 sequential receipt
 * reclamation, B-2 delayed tombstone/work cleanup, unified multi-pipeline job commit barriers,
 * savepoint baseline inheritance, and paginated Web queries.
 *
 * <p>Commercial single-pipeline jobs and WT multi-pipeline jobs share this exact implementation.
 * All cross-key work executes outside Hazelcast partition threads using bounded step budgets.
 */
@Slf4j
public class MetricsArchiveCoordinator {

    /** Callback used to retire worker-local task group contexts with full identity verification. */
    @FunctionalInterface
    public interface WorkerContextCleaner {

        /**
         * Attempts to retire a worker-local context for a settled task group.
         *
         * @param jobRunId owning job run ID
         * @param location task group location
         * @param targetMemberUuid expected worker member UUID
         * @return {@code true} if confirmed cleaned or member UUID is permanently offline and
         *     storage rejects stale writes
         */
        boolean cleanWorkerContext(
                String jobRunId, TaskGroupLocation location, String targetMemberUuid);
    }

    /** External query status returned to Web and legacy adapters. */
    public enum QueryStatus {
        PENDING,
        READY,
        EXPIRED,
        UNKNOWN
    }

    /** Summary response for run-level archive status queries. */
    public static final class RunStatusView {
        private final QueryStatus status;
        private final String jobRunId;
        private final long jobId;
        private final String jobCommitId;
        private final long manifestVersion;
        private final int expectedPipelineCount;
        private final long webDeadlineMs;
        private final long engineExpireAtMs;

        public RunStatusView(
                QueryStatus status,
                String jobRunId,
                long jobId,
                String jobCommitId,
                long manifestVersion,
                int expectedPipelineCount,
                long webDeadlineMs,
                long engineExpireAtMs) {
            this.status = status;
            this.jobRunId = jobRunId;
            this.jobId = jobId;
            this.jobCommitId = jobCommitId;
            this.manifestVersion = manifestVersion;
            this.expectedPipelineCount = expectedPipelineCount;
            this.webDeadlineMs = webDeadlineMs;
            this.engineExpireAtMs = engineExpireAtMs;
        }

        public QueryStatus getStatus() {
            return status;
        }

        public String getJobRunId() {
            return jobRunId;
        }

        public long getJobId() {
            return jobId;
        }

        public String getJobCommitId() {
            return jobCommitId;
        }

        public long getManifestVersion() {
            return manifestVersion;
        }

        public int getExpectedPipelineCount() {
            return expectedPipelineCount;
        }

        public long getWebDeadlineMs() {
            return webDeadlineMs;
        }

        public long getEngineExpireAtMs() {
            return engineExpireAtMs;
        }
    }

    /** Paginated response for reading committed per-pipeline history records. */
    public static final class HistoryPageView {
        private final QueryStatus status;
        private final String jobCommitId;
        private final List<PipelineHistoryRecord> items;
        private final Integer nextAfterPipelineId;
        private final boolean hasMore;

        public HistoryPageView(
                QueryStatus status,
                String jobCommitId,
                List<PipelineHistoryRecord> items,
                Integer nextAfterPipelineId,
                boolean hasMore) {
            this.status = status;
            this.jobCommitId = jobCommitId;
            this.items =
                    items == null
                            ? Collections.emptyList()
                            : Collections.unmodifiableList(new ArrayList<>(items));
            this.nextAfterPipelineId = nextAfterPipelineId;
            this.hasMore = hasMore;
        }

        public QueryStatus getStatus() {
            return status;
        }

        public String getJobCommitId() {
            return jobCommitId;
        }

        public List<PipelineHistoryRecord> getItems() {
            return items;
        }

        public Integer getNextAfterPipelineId() {
            return nextAfterPipelineId;
        }

        public boolean isHasMore() {
            return hasMore;
        }
    }

    /** Result of claiming an independent savepoint metrics baseline for a resuming run. */
    public static final class SavepointClaimResult {
        private final SavepointBaselineEntryProcessor.Outcome outcome;
        private final SavepointBaselineRecord record;

        public SavepointClaimResult(
                SavepointBaselineEntryProcessor.Outcome outcome, SavepointBaselineRecord record) {
            this.outcome = outcome;
            this.record = record;
        }

        public SavepointBaselineEntryProcessor.Outcome getOutcome() {
            return outcome;
        }

        public SavepointBaselineRecord getRecord() {
            return record;
        }
    }

    /** Default cluster clock-skew safety margin (30 seconds). */
    public static final long DEFAULT_CLOCK_SKEW_MARGIN_MS = TimeUnit.SECONDS.toMillis(30);

    private static final Set<String> ADDITIVE_COUNTER_PREFIXES =
            new HashSet<>(
                    Arrays.asList(
                            MetricNames.SOURCE_RECEIVED_COUNT,
                            MetricNames.SOURCE_RECEIVED_BYTES,
                            MetricNames.SINK_WRITE_COUNT,
                            MetricNames.SINK_WRITE_BYTES));

    private static final Set<String> MAX_METRIC_PREFIXES =
            new HashSet<>(Collections.singletonList(MetricNames.INTERMEDIATE_QUEUE_SIZE));

    private final IMap<String, RunArchiveRecord> runArchiveMap;
    private final IMap<Object, Object> groupStateMap;
    private final IMap<Object, Object> pipelineArchiveMap;
    private final IMap<String, SavepointBaselineRecord> savepointBaselineMap;
    private final long clockSkewMarginMs;
    private final int maxPipelineHistoryBytes;

    /**
     * Creates a metrics archive coordinator with default clock-skew margin and 512 KiB per-pipeline
     * history budget.
     *
     * @param runArchiveMap distributed map for {@code Run(jobRunId)}
     * @param groupStateMap distributed map for {@code Group} and {@code Receipt}
     * @param pipelineArchiveMap distributed map for {@code Work} and {@code History}
     * @param savepointBaselineMap distributed map for independent savepoint baselines
     */
    public MetricsArchiveCoordinator(
            IMap<String, RunArchiveRecord> runArchiveMap,
            IMap<Object, Object> groupStateMap,
            IMap<Object, Object> pipelineArchiveMap,
            IMap<String, SavepointBaselineRecord> savepointBaselineMap) {
        this(
                runArchiveMap,
                groupStateMap,
                pipelineArchiveMap,
                savepointBaselineMap,
                DEFAULT_CLOCK_SKEW_MARGIN_MS,
                PipelineHistoryRecord.DEFAULT_MAX_HISTORY_BYTES);
    }

    /**
     * Creates a metrics archive coordinator with explicit safety margin and per-pipeline history
     * byte budget.
     *
     * @param runArchiveMap distributed map for {@code Run(jobRunId)}
     * @param groupStateMap distributed map for {@code Group} and {@code Receipt}
     * @param pipelineArchiveMap distributed map for {@code Work} and {@code History}
     * @param savepointBaselineMap distributed map for independent savepoint baselines
     * @param clockSkewMarginMs cluster clock-skew safety margin
     * @param maxPipelineHistoryBytes maximum serialized blob bytes per pipeline history record
     */
    public MetricsArchiveCoordinator(
            IMap<String, RunArchiveRecord> runArchiveMap,
            IMap<Object, Object> groupStateMap,
            IMap<Object, Object> pipelineArchiveMap,
            IMap<String, SavepointBaselineRecord> savepointBaselineMap,
            long clockSkewMarginMs,
            int maxPipelineHistoryBytes) {
        this.runArchiveMap = runArchiveMap;
        this.groupStateMap = groupStateMap;
        this.pipelineArchiveMap = pipelineArchiveMap;
        this.savepointBaselineMap = savepointBaselineMap;
        this.clockSkewMarginMs = Math.max(0L, clockSkewMarginMs);
        this.maxPipelineHistoryBytes =
                maxPipelineHistoryBytes > 0
                        ? maxPipelineHistoryBytes
                        : PipelineHistoryRecord.DEFAULT_MAX_HISTORY_BYTES;
    }

    /**
     * Registers a new run manifest and pre-creates {@code PENDING} history slots for every expected
     * pipeline so later publications never create missing keys.
     *
     * @param jobRunId unique job run identifier
     * @param jobId SeaTunnel job identifier
     * @param expectedPipelineIds expected pipeline identifiers
     * @param manifestVersion manifest version
     * @param savepointId optional savepoint identifier
     * @return registration outcome on the parent run key
     */
    public RunArchiveEntryProcessor.Outcome registerRun(
            String jobRunId,
            long jobId,
            List<Integer> expectedPipelineIds,
            long manifestVersion,
            String savepointId) {
        RunArchiveEntryProcessor.Outcome outcome =
                runArchiveMap.executeOnKey(
                        jobRunId,
                        RunArchiveEntryProcessor.registerRun(
                                jobId, expectedPipelineIds, manifestVersion, savepointId));
        if (outcome == RunArchiveEntryProcessor.Outcome.APPLIED
                || outcome == RunArchiveEntryProcessor.Outcome.ALREADY_APPLIED) {
            for (Integer pid : expectedPipelineIds) {
                pipelineArchiveMap.executeOnKey(
                        new PipelineHistoryKey(jobRunId, pid),
                        PipelineHistoryEntryProcessor.precreatePending(
                                jobRunId, jobId, pid, manifestVersion));
            }
        }
        return outcome;
    }

    /**
     * Atomically authorizes first dispatch for a pipeline on {@code Run(jobRunId)} and ensures its
     * {@code Work(jobRunId, pipelineId)} exists.
     *
     * @param jobRunId job run identifier
     * @param jobId job identifier
     * @param pipelineId pipeline identifier
     * @param manifestVersion expected manifest version
     * @param expectedGroups expected task group locations
     * @param savepointHandoverRequired whether savepoint handover must finish before cleanup
     * @return authorization outcome (only {@code APPLIED} or {@code ALREADY_APPLIED} permits
     *     dispatch)
     */
    public RunArchiveEntryProcessor.Outcome authorizePipelineDispatch(
            String jobRunId,
            long jobId,
            int pipelineId,
            long manifestVersion,
            Set<TaskGroupLocation> expectedGroups,
            boolean savepointHandoverRequired) {
        RunArchiveEntryProcessor.Outcome outcome =
                runArchiveMap.executeOnKey(
                        jobRunId, RunArchiveEntryProcessor.authorizePipelineDispatch(pipelineId));
        if (outcome == RunArchiveEntryProcessor.Outcome.APPLIED
                || outcome == RunArchiveEntryProcessor.Outcome.ALREADY_APPLIED) {
            pipelineArchiveMap.executeOnKey(
                    new PipelineWorkKey(jobRunId, pipelineId),
                    PipelineWorkEntryProcessor.createOrEnsure(
                            jobRunId,
                            jobId,
                            pipelineId,
                            manifestVersion,
                            expectedGroups,
                            true,
                            savepointHandoverRequired));
        }
        return outcome;
    }

    /**
     * Persistently records an authorized attempt's {@code attemptSeq} (updating N and maxD on
     * {@code Work}) and pre-creates {@code Group} (on first attempt) and {@code Receipt} prior to
     * dispatching the worker.
     *
     * @param jobRunId owning job run ID
     * @param pipelineId pipeline ID
     * @param location task group location
     * @param ownerEpoch scheduling owner epoch
     * @param attemptSeq monotonic 1-based attempt sequence
     * @param executionId unique execution ID
     * @param targetMemberUuid assigned worker member UUID
     * @param deadlineMs non-renewable creation deadline D
     * @param nowMs deterministic current time checked against D
     * @param isFirstAttempt {@code true} to initialize {@code Group} on first deployment
     * @return {@code true} only when Work, Group (if first), and Receipt are all created/matched
     */
    public boolean authorizeAndPrepareAttempt(
            String jobRunId,
            int pipelineId,
            TaskGroupLocation location,
            long ownerEpoch,
            int attemptSeq,
            long executionId,
            String targetMemberUuid,
            long deadlineMs,
            long nowMs,
            boolean isFirstAttempt) {
        PipelineWorkEntryProcessor.Outcome workOutcome =
                (PipelineWorkEntryProcessor.Outcome)
                        pipelineArchiveMap.executeOnKey(
                                new PipelineWorkKey(jobRunId, pipelineId),
                                PipelineWorkEntryProcessor.recordAuthorizedAttempt(
                                        location, attemptSeq, deadlineMs, targetMemberUuid));
        if (workOutcome != PipelineWorkEntryProcessor.Outcome.APPLIED
                && workOutcome != PipelineWorkEntryProcessor.Outcome.ALREADY_APPLIED) {
            return false;
        }
        if (isFirstAttempt) {
            GroupStateEntryProcessor.Outcome groupOutcome =
                    (GroupStateEntryProcessor.Outcome)
                            groupStateMap.executeOnKey(
                                    new GroupStateKey(jobRunId, location),
                                    GroupStateEntryProcessor.initFirst(
                                            ownerEpoch,
                                            attemptSeq,
                                            executionId,
                                            targetMemberUuid,
                                            deadlineMs,
                                            nowMs));
            if (groupOutcome != GroupStateEntryProcessor.Outcome.APPLIED
                    && groupOutcome != GroupStateEntryProcessor.Outcome.ALREADY_APPLIED) {
                return false;
            }
        }
        InitExecutionReceiptEntryProcessor.Result receiptResult =
                (InitExecutionReceiptEntryProcessor.Result)
                        groupStateMap.executeOnKey(
                                new ExecutionReceiptKey(jobRunId, location, attemptSeq),
                                new InitExecutionReceiptEntryProcessor(
                                        executionId, targetMemberUuid, deadlineMs, nowMs));
        return receiptResult == InitExecutionReceiptEntryProcessor.Result.CREATED
                || receiptResult == InitExecutionReceiptEntryProcessor.Result.ALREADY_EXISTS;
    }

    /**
     * Enforces the B-2 three-condition guard before issuing a new first-creation authorization on a
     * still-empty group key after an earlier creation attempt expired past {@code D}.
     *
     * @param jobRunId owning job run ID
     * @param pipelineId pipeline ID
     * @param location task group location
     * @param safeNowMs trusted clock reading
     * @param clockTrusted whether cluster clock is confirmed trustworthy
     * @param hasPendingDispatch whether any earlier dispatch for this location is still unresolved
     * @param oldIntentSettled whether all prior creation intents are confirmed settled
     * @return {@code true} only when all three B-2 conditions hold and the group key is empty
     */
    public boolean canReauthorizeEmptyGroupAfterInitTimeout(
            String jobRunId,
            int pipelineId,
            TaskGroupLocation location,
            long safeNowMs,
            boolean clockTrusted,
            boolean hasPendingDispatch,
            boolean oldIntentSettled) {
        if (!clockTrusted || hasPendingDispatch || !oldIntentSettled) {
            return false;
        }
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null
                || run.isDispatchClosed()
                || run.getStatus() != RunArchiveRecord.Status.ACTIVE) {
            return false;
        }
        Object rawGroup = groupStateMap.get(new GroupStateKey(jobRunId, location));
        if (rawGroup != null) {
            return false;
        }
        Object rawWork = pipelineArchiveMap.get(new PipelineWorkKey(jobRunId, pipelineId));
        if (!(rawWork instanceof PipelineWorkRecord)) {
            return false;
        }
        PipelineWorkRecord work = (PipelineWorkRecord) rawWork;
        if (work.isCreateEligibilityClosed()) {
            return false;
        }
        long maxD = work.getMaxDeadlineMs(location);
        return maxD > 0L && safeNowMs >= maxD + clockSkewMarginMs;
    }

    /**
     * Performs an atomic 101-to-102 replacement with predecessor handover: registers intent, seals
     * the predecessor receipt (preferring terminal sample, falling back to sealed backup, or
     * marking missing), merges the predecessor base once, activates the successor, and pre-creates
     * the successor receipt.
     *
     * @param jobRunId owning job run ID
     * @param pipelineId pipeline ID
     * @param location task group location
     * @param ownerEpoch scheduling owner epoch
     * @param fromAttemptSeq predecessor attempt sequence
     * @param fromExecutionId predecessor execution ID
     * @param toAttemptSeq successor attempt sequence
     * @param toExecutionId successor execution ID
     * @param toMemberUuid successor worker member UUID
     * @param toDeadlineMs successor creation deadline D
     * @param nowMs deterministic current time
     * @return {@code true} when handover and successor activation succeeded
     */
    public boolean replaceGroupExecutionWithHandover(
            String jobRunId,
            int pipelineId,
            TaskGroupLocation location,
            long ownerEpoch,
            int fromAttemptSeq,
            long fromExecutionId,
            int toAttemptSeq,
            long toExecutionId,
            String toMemberUuid,
            long toDeadlineMs,
            long nowMs) {
        PipelineWorkEntryProcessor.Outcome workOutcome =
                (PipelineWorkEntryProcessor.Outcome)
                        pipelineArchiveMap.executeOnKey(
                                new PipelineWorkKey(jobRunId, pipelineId),
                                PipelineWorkEntryProcessor.recordAuthorizedAttempt(
                                        location, toAttemptSeq, toDeadlineMs, toMemberUuid));
        if (workOutcome != PipelineWorkEntryProcessor.Outcome.APPLIED
                && workOutcome != PipelineWorkEntryProcessor.Outcome.ALREADY_APPLIED) {
            return false;
        }

        GroupStateKey groupKey = new GroupStateKey(jobRunId, location);
        GroupStateEntryProcessor.Outcome intentOutcome =
                (GroupStateEntryProcessor.Outcome)
                        groupStateMap.executeOnKey(
                                groupKey,
                                GroupStateEntryProcessor.registerReplaceIntent(
                                        ownerEpoch,
                                        fromAttemptSeq,
                                        fromExecutionId,
                                        toAttemptSeq,
                                        toExecutionId,
                                        toMemberUuid,
                                        toDeadlineMs));
        if (intentOutcome != GroupStateEntryProcessor.Outcome.APPLIED
                && intentOutcome != GroupStateEntryProcessor.Outcome.ALREADY_APPLIED) {
            return false;
        }

        GroupStateRecord groupSnapshot = (GroupStateRecord) groupStateMap.get(groupKey);
        if (groupSnapshot == null) {
            return false;
        }
        if (groupSnapshot.getPhase() == GroupStateRecord.Phase.ACTIVE
                && groupSnapshot.getCurrentAttemptSeq() == toAttemptSeq
                && groupSnapshot.getCurrentExecutionId() == toExecutionId) {
            // Replacement already completed before replay; ensure successor receipt exists without
            // re-adding predecessor metrics.
            InitExecutionReceiptEntryProcessor.Result ensureReceipt =
                    (InitExecutionReceiptEntryProcessor.Result)
                            groupStateMap.executeOnKey(
                                    new ExecutionReceiptKey(jobRunId, location, toAttemptSeq),
                                    new InitExecutionReceiptEntryProcessor(
                                            toExecutionId, toMemberUuid, toDeadlineMs, nowMs));
            return ensureReceipt == InitExecutionReceiptEntryProcessor.Result.CREATED
                    || ensureReceipt == InitExecutionReceiptEntryProcessor.Result.ALREADY_EXISTS;
        }

        // Seal predecessor receipt (preferring accepted terminal sample over backup).
        ExecutionReceiptKey fromReceiptKey =
                new ExecutionReceiptKey(jobRunId, location, fromAttemptSeq);
        ExecutionReceiptRecord fromReceipt =
                (ExecutionReceiptRecord) groupStateMap.get(fromReceiptKey);
        TerminalMetricsSummary backupFallback = null;
        if (fromReceipt != null && fromReceipt.getTerminalSummary() == null) {
            groupStateMap.executeOnKey(
                    groupKey, GroupStateEntryProcessor.sealBackup(fromAttemptSeq, fromExecutionId));
            GroupStateRecord sealedGroup = (GroupStateRecord) groupStateMap.get(groupKey);
            if (sealedGroup != null) {
                backupFallback = sealedGroup.getLatestBackupSummary();
            }
        }
        ExecutionReceiptRecord sealedFrom =
                (ExecutionReceiptRecord)
                        groupStateMap.executeOnKey(
                                fromReceiptKey,
                                new SealExecutionReceiptEntryProcessor(
                                        fromExecutionId,
                                        backupFallback,
                                        nowMs,
                                        "predecessor_handover"));

        // Merge prior accumulated predecessor base + newly sealed predecessor once.
        MergedBlob merged =
                mergeAdditiveBlobs(
                        groupSnapshot.getPredecessorBaseBlob(),
                        groupSnapshot.getPredecessorQuality(),
                        groupSnapshot.getPredecessorDegradationReason(),
                        sealedFrom != null && sealedFrom.getDecidedSummary() != null
                                ? sealedFrom.getDecidedSummary().getCompressedMetricsBlob()
                                : null,
                        sealedFrom != null
                                ? sealedFrom.getDecidedQuality()
                                : MetricsQuality.MISSING,
                        sealedFrom != null ? sealedFrom.getDecisionNote() : "missing_predecessor");

        // Pre-create successor receipt before activating successor.
        InitExecutionReceiptEntryProcessor.Result successorReceipt =
                (InitExecutionReceiptEntryProcessor.Result)
                        groupStateMap.executeOnKey(
                                new ExecutionReceiptKey(jobRunId, location, toAttemptSeq),
                                new InitExecutionReceiptEntryProcessor(
                                        toExecutionId, toMemberUuid, toDeadlineMs, nowMs));
        if (successorReceipt != InitExecutionReceiptEntryProcessor.Result.CREATED
                && successorReceipt != InitExecutionReceiptEntryProcessor.Result.ALREADY_EXISTS) {
            return false;
        }

        GroupStateEntryProcessor.Outcome handoverOutcome =
                (GroupStateEntryProcessor.Outcome)
                        groupStateMap.executeOnKey(
                                groupKey,
                                GroupStateEntryProcessor.completeReplaceHandover(
                                        ownerEpoch,
                                        toAttemptSeq,
                                        toExecutionId,
                                        merged.blob,
                                        merged.quality,
                                        merged.reason));
        return handoverOutcome == GroupStateEntryProcessor.Outcome.APPLIED
                || handoverOutcome == GroupStateEntryProcessor.Outcome.ALREADY_APPLIED;
    }

    /**
     * Idempotently seals remaining open receipts for a pipeline, aggregates predecessor bases plus
     * final receipts outside partition threads, publishes bounded {@code History(jobRunId,
     * pipelineId)}, compacts {@code Group} records into tombstones, and transitions {@code Work}
     * into {@link PipelineWorkRecord.Stage#CLEANUP_COMPACTED} (B-2).
     *
     * <p>Shared by {@code SubPlan.restorePipelineState()}, the Coordinator background scanner, and
     * {@code cleanupTerminalZombieJob()}.
     *
     * @param jobRunId owning job run ID
     * @param pipelineId pipeline ID
     * @param terminalPipelineStatus terminal pipeline status name
     * @param nowMs deterministic current timestamp
     * @return published or existing {@link PipelineHistoryRecord}, or {@code null} if run/slot is
     *     missing or expired
     */
    public PipelineHistoryRecord archivePipeline(
            String jobRunId, int pipelineId, String terminalPipelineStatus, long nowMs) {
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null || run.getStatus() == RunArchiveRecord.Status.EXPIRED) {
            return null;
        }
        if (run.getEngineExpireAtMs() > 0L && nowMs >= run.getEngineExpireAtMs()) {
            return null;
        }

        PipelineHistoryKey historyKey = new PipelineHistoryKey(jobRunId, pipelineId);
        Object rawHistory = pipelineArchiveMap.get(historyKey);
        if (rawHistory instanceof PipelineHistoryRecord) {
            PipelineHistoryRecord existing = (PipelineHistoryRecord) rawHistory;
            if (existing.getStatus() == PipelineHistoryRecord.Status.READY) {
                ensureWorkCompacted(jobRunId, pipelineId, terminalPipelineStatus, existing, nowMs);
                return existing;
            }
            if (existing.getStatus() == PipelineHistoryRecord.Status.EXPIRED) {
                return existing;
            }
        } else {
            // Never create missing history slot during publish.
            return null;
        }

        PipelineWorkKey workKey = new PipelineWorkKey(jobRunId, pipelineId);
        Object rawWork = pipelineArchiveMap.get(workKey);
        PipelineWorkRecord work =
                rawWork instanceof PipelineWorkRecord ? (PipelineWorkRecord) rawWork : null;

        boolean authorizedOnRun = run.isPipelineAuthorized(pipelineId);
        if (!authorizedOnRun && (work == null || !work.isDispatchAuthorized())) {
            // Proven never dispatched (e.g. pending cancel / pending stop / resource rejection).
            return publishNeverDispatchedHistory(
                    run, historyKey, workKey, work, terminalPipelineStatus, nowMs);
        }

        if (work == null) {
            // Dispatch was authorized on Run, yet Work is missing: do not fabricate zero!
            return publishMissingHistory(
                    run,
                    historyKey,
                    terminalPipelineStatus,
                    "authorized_without_work_evidence",
                    nowMs);
        }

        List<TaskGroupLocation> sortedGroups = new ArrayList<>(work.getExpectedGroups());
        sortedGroups.sort(Comparator.comparingLong(TaskGroupLocation::getTaskGroupId));

        MergedBlob aggregated = new MergedBlob(new byte[0], null, null);
        long latestSampledAtMs = 0L;
        boolean anyTruncated = false;
        int totalOmitted = 0;

        for (TaskGroupLocation loc : sortedGroups) {
            int maxSeq = work.getMaxAttemptSeq(loc);
            GroupStateKey groupKey = new GroupStateKey(jobRunId, loc);
            Object rawGroup = groupStateMap.get(groupKey);
            GroupStateRecord group =
                    rawGroup instanceof GroupStateRecord ? (GroupStateRecord) rawGroup : null;

            if (maxSeq <= 0) {
                // Authorized pipeline, but this specific group was never assigned an attemptSeq.
                aggregated =
                        mergeAdditiveBlobs(
                                aggregated.blob,
                                aggregated.quality,
                                aggregated.reason,
                                null,
                                MetricsQuality.MISSING,
                                "group_never_attempted:" + loc.getTaskGroupId());
                continue;
            }

            // Include accumulated predecessor base from prior 101->102 replacements, if any.
            if (group != null && group.getPredecessorBaseBlob() != null) {
                aggregated =
                        mergeAdditiveBlobs(
                                aggregated.blob,
                                aggregated.quality,
                                aggregated.reason,
                                group.getPredecessorBaseBlob(),
                                group.getPredecessorQuality(),
                                group.getPredecessorDegradationReason());
            }

            ExecutionReceiptKey latestReceiptKey = new ExecutionReceiptKey(jobRunId, loc, maxSeq);
            Object rawReceipt = groupStateMap.get(latestReceiptKey);
            ExecutionReceiptRecord receipt =
                    rawReceipt instanceof ExecutionReceiptRecord
                            ? (ExecutionReceiptRecord) rawReceipt
                            : null;
            if (receipt == null) {
                aggregated =
                        mergeAdditiveBlobs(
                                aggregated.blob,
                                aggregated.quality,
                                aggregated.reason,
                                null,
                                MetricsQuality.MISSING,
                                "missing_receipt:" + loc.getTaskGroupId() + ":" + maxSeq);
                continue;
            }

            if (receipt.getPhase() == ExecutionReceiptRecord.Phase.OPEN) {
                TerminalMetricsSummary backupFallback = null;
                if (receipt.getTerminalSummary() == null && group != null) {
                    groupStateMap.executeOnKey(
                            groupKey,
                            GroupStateEntryProcessor.sealBackup(maxSeq, receipt.getExecutionId()));
                    GroupStateRecord sealedGroup = (GroupStateRecord) groupStateMap.get(groupKey);
                    if (sealedGroup != null) {
                        backupFallback = sealedGroup.getLatestBackupSummary();
                    }
                }
                receipt =
                        (ExecutionReceiptRecord)
                                groupStateMap.executeOnKey(
                                        latestReceiptKey,
                                        new SealExecutionReceiptEntryProcessor(
                                                receipt.getExecutionId(),
                                                backupFallback,
                                                nowMs,
                                                "pipeline_archive_seal"));
            }

            if (receipt == null) {
                aggregated =
                        mergeAdditiveBlobs(
                                aggregated.blob,
                                aggregated.quality,
                                aggregated.reason,
                                null,
                                MetricsQuality.MISSING,
                                "seal_failed:" + loc.getTaskGroupId());
                continue;
            }

            TerminalMetricsSummary decidedSummary = receipt.getDecidedSummary();
            if (decidedSummary != null) {
                latestSampledAtMs = Math.max(latestSampledAtMs, decidedSummary.getSampledAtMs());
                if (decidedSummary.isTruncated()) {
                    anyTruncated = true;
                    totalOmitted += decidedSummary.getOmittedMeasurementCount();
                }
            }
            aggregated =
                    mergeAdditiveBlobs(
                            aggregated.blob,
                            aggregated.quality,
                            aggregated.reason,
                            decidedSummary == null
                                    ? null
                                    : decidedSummary.getCompressedMetricsBlob(),
                            receipt.getDecidedQuality(),
                            receipt.getDecisionNote());
        }

        MetricsQuality finalQuality =
                aggregated.quality == null ? MetricsQuality.NOT_APPLICABLE : aggregated.quality;
        byte[] finalBlob = aggregated.blob == null ? new byte[0] : aggregated.blob;
        String finalReason = aggregated.reason;
        if (finalBlob.length > maxPipelineHistoryBytes) {
            TruncatedBlob trimmed = trimBlobToBudget(finalBlob, maxPipelineHistoryBytes);
            finalBlob = trimmed.blob;
            anyTruncated = true;
            totalOmitted += trimmed.omitted;
            finalReason = appendReason(finalReason, "history_budget_exceeded");
            if (finalQuality == MetricsQuality.COMPLETE) {
                finalQuality = MetricsQuality.PARTIAL;
            }
        }

        String fingerprint =
                TerminalMetricsSnapshotBuilder.computeFingerprint(
                        jobRunId + ":" + pipelineId + ":" + run.getManifestVersion(),
                        finalQuality,
                        finalReason,
                        anyTruncated,
                        totalOmitted,
                        finalBlob);
        String pipelineCommitId =
                computeCommitId(
                        "pipeline",
                        jobRunId,
                        String.valueOf(pipelineId),
                        String.valueOf(run.getManifestVersion()),
                        fingerprint);

        PipelineHistoryEntryProcessor.Outcome publishOutcome =
                (PipelineHistoryEntryProcessor.Outcome)
                        pipelineArchiveMap.executeOnKey(
                                historyKey,
                                PipelineHistoryEntryProcessor.publishReady(
                                        run.getManifestVersion(),
                                        pipelineCommitId,
                                        finalQuality,
                                        finalReason,
                                        anyTruncated,
                                        totalOmitted,
                                        finalBlob,
                                        fingerprint,
                                        latestSampledAtMs > 0L ? latestSampledAtMs : nowMs,
                                        nowMs,
                                        run.getEngineExpireAtMs()));
        if (publishOutcome != PipelineHistoryEntryProcessor.Outcome.APPLIED
                && publishOutcome != PipelineHistoryEntryProcessor.Outcome.ALREADY_APPLIED) {
            log.warn(
                    "Pipeline history publish did not succeed for runId={}, pipelineId={}: {}",
                    jobRunId,
                    pipelineId,
                    publishOutcome);
            return null;
        }

        PipelineHistoryRecord published =
                (PipelineHistoryRecord) pipelineArchiveMap.get(historyKey);
        if (published == null || published.getStatus() != PipelineHistoryRecord.Status.READY) {
            return null;
        }

        // Only after History READY is confirmed, hand over savepoint baseline (if required),
        // compact Group records to tombstones, and transition Work to CLEANUP_COMPACTED (B-2).
        if (work.isSavepointHandoverRequired()
                && !work.isSavepointHandoverDone()
                && run.getSavepointId() != null) {
            storeSavepointBaseline(
                    run.getJobId(),
                    run.getJobRunId(),
                    run.getSavepointId(),
                    published.getCompressedMetricsBlob(),
                    published.getQuality(),
                    published.getDegradationReason(),
                    nowMs,
                    0L);
            pipelineArchiveMap.executeOnKey(
                    workKey, PipelineWorkEntryProcessor.markSavepointHandoverDone());
        }

        for (TaskGroupLocation loc : sortedGroups) {
            groupStateMap.executeOnKey(
                    new GroupStateKey(jobRunId, loc),
                    GroupStateEntryProcessor.closeToTombstone(nowMs));
        }
        ensureWorkCompacted(jobRunId, pipelineId, terminalPipelineStatus, published, nowMs);
        return published;
    }

    /**
     * Executes one bounded B-1 + B-2 cleanup step for a compacted pipeline work item.
     *
     * <p>Reclaims historical receipts sequentially from each group's cursor to {@code N}, retires
     * worker contexts with identity verification, removes {@code Group} closed tombstones only
     * after {@code safeNowMs >= maxD + clockSkewMarginMs} with a trusted clock, and finally deletes
     * {@code Work} only when every obligation is settled.
     *
     * @param jobRunId owning job run ID
     * @param pipelineId pipeline ID
     * @param safeNowMs trusted clock reading
     * @param clockTrusted whether cluster clock is confirmed trustworthy
     * @param maxReceiptSteps maximum receipt keys inspected in this step
     * @param workerCleaner optional worker context cleaner callback
     * @return {@code true} if {@code Work} has been physically deleted (or is already absent)
     */
    public boolean reclaimPipelineWorkStep(
            String jobRunId,
            int pipelineId,
            long safeNowMs,
            boolean clockTrusted,
            int maxReceiptSteps,
            WorkerContextCleaner workerCleaner) {
        PipelineWorkKey workKey = new PipelineWorkKey(jobRunId, pipelineId);
        Object rawWork = pipelineArchiveMap.get(workKey);
        if (rawWork == null) {
            return true;
        }
        if (!(rawWork instanceof PipelineWorkRecord)) {
            return false;
        }
        PipelineWorkRecord work = (PipelineWorkRecord) rawWork;
        if (work.getStage() != PipelineWorkRecord.Stage.CLEANUP_COMPACTED) {
            return false;
        }

        int budget = Math.max(1, maxReceiptSteps);
        int stepsUsed = 0;
        long earliestRetryMs = 0L;

        for (TaskGroupLocation loc : work.getExpectedGroups()) {
            // 1. Settle worker-local context cleanup target if still pending.
            String targetUuid = work.getWorkerCleanTargets().get(loc);
            if (targetUuid != null && !work.getWorkerCleanedGroups().contains(loc)) {
                boolean cleaned =
                        workerCleaner == null
                                || workerCleaner.cleanWorkerContext(jobRunId, loc, targetUuid);
                if (cleaned) {
                    pipelineArchiveMap.executeOnKey(
                            workKey, PipelineWorkEntryProcessor.markWorkerCleaned(loc));
                }
            }

            // 2. B-1 sequential receipt reclamation from cursor .. N.
            int cursor = work.getReclaimCursor(loc);
            int maxSeq = work.getMaxAttemptSeq(loc);
            long groupMaxD = work.getMaxDeadlineMs(loc);

            while (cursor <= maxSeq && stepsUsed < budget) {
                stepsUsed++;
                ExecutionReceiptKey rKey = new ExecutionReceiptKey(jobRunId, loc, cursor);
                Object rawReceipt = groupStateMap.get(rKey);
                if (rawReceipt == null) {
                    // Key already deleted (e.g. failover between delete and cursor advance) or
                    // never created: advance cursor only once old creation deadline is safely past.
                    long safeThreshold = groupMaxD + clockSkewMarginMs;
                    if (clockTrusted && (groupMaxD <= 0L || safeNowMs >= safeThreshold)) {
                        PipelineWorkEntryProcessor.Outcome adv =
                                (PipelineWorkEntryProcessor.Outcome)
                                        pipelineArchiveMap.executeOnKey(
                                                workKey,
                                                PipelineWorkEntryProcessor.advanceReclaimCursor(
                                                        loc, cursor, cursor + 1));
                        if (adv == PipelineWorkEntryProcessor.Outcome.APPLIED
                                || adv == PipelineWorkEntryProcessor.Outcome.ALREADY_APPLIED) {
                            cursor++;
                            continue;
                        }
                    } else if (groupMaxD > 0L) {
                        earliestRetryMs = minPositive(earliestRetryMs, safeThreshold);
                    }
                    break;
                }
                if (!(rawReceipt instanceof ExecutionReceiptRecord)) {
                    break;
                }
                ExecutionReceiptRecord receipt = (ExecutionReceiptRecord) rawReceipt;
                if (receipt.getPhase() == ExecutionReceiptRecord.Phase.OPEN) {
                    // Seal residual open receipt before reclaiming.
                    receipt =
                            (ExecutionReceiptRecord)
                                    groupStateMap.executeOnKey(
                                            rKey,
                                            new SealExecutionReceiptEntryProcessor(
                                                    receipt.getExecutionId(),
                                                    null,
                                                    safeNowMs,
                                                    "reclaim_close_open"));
                    if (receipt == null) {
                        break;
                    }
                }
                long receiptSafeThreshold = receipt.getCreateDeadlineMs() + clockSkewMarginMs;
                boolean canDeletePhysically =
                        clockTrusted
                                && (receipt.getCreateDeadlineMs() <= 0L
                                        || safeNowMs >= receiptSafeThreshold);
                if (!canDeletePhysically) {
                    // Compact payload bytes immediately while retaining dedup credentials until D +
                    // skew.
                    if (receipt.getPhase() == ExecutionReceiptRecord.Phase.DECIDED) {
                        groupStateMap.executeOnKey(
                                rKey,
                                new DeleteExecutionReceiptEntryProcessor(
                                        receipt.getExecutionId(),
                                        receipt.getVersion(),
                                        true,
                                        safeNowMs,
                                        clockSkewMarginMs));
                    }
                    earliestRetryMs = minPositive(earliestRetryMs, receiptSafeThreshold);
                    break;
                }
                DeleteExecutionReceiptEntryProcessor.Result del =
                        (DeleteExecutionReceiptEntryProcessor.Result)
                                groupStateMap.executeOnKey(
                                        rKey,
                                        new DeleteExecutionReceiptEntryProcessor(
                                                receipt.getExecutionId(),
                                                receipt.getVersion(),
                                                false,
                                                safeNowMs,
                                                clockSkewMarginMs));
                if (del == DeleteExecutionReceiptEntryProcessor.Result.DELETED
                        || del == DeleteExecutionReceiptEntryProcessor.Result.ABSENT) {
                    PipelineWorkEntryProcessor.Outcome adv =
                            (PipelineWorkEntryProcessor.Outcome)
                                    pipelineArchiveMap.executeOnKey(
                                            workKey,
                                            PipelineWorkEntryProcessor.advanceReclaimCursor(
                                                    loc, cursor, cursor + 1));
                    if (adv == PipelineWorkEntryProcessor.Outcome.APPLIED
                            || adv == PipelineWorkEntryProcessor.Outcome.ALREADY_APPLIED) {
                        cursor++;
                        continue;
                    }
                }
                break;
            }

            // 3. B-2 group tombstone physical deletion once receipts & worker cleanup are settled
            // and trusted clock passed maxD + clockSkewMarginMs.
            if (cursor > maxSeq && !work.getGroupTombstoneDeleted().contains(loc)) {
                long groupSafeThreshold = groupMaxD + clockSkewMarginMs;
                if (!clockTrusted || (groupMaxD > 0L && safeNowMs < groupSafeThreshold)) {
                    if (groupMaxD > 0L) {
                        earliestRetryMs = minPositive(earliestRetryMs, groupSafeThreshold);
                    }
                    continue;
                }
                GroupStateKey gKey = new GroupStateKey(jobRunId, loc);
                Object rawGroup = groupStateMap.get(gKey);
                if (rawGroup == null) {
                    if (work.isCreateEligibilityClosed()) {
                        pipelineArchiveMap.executeOnKey(
                                workKey, PipelineWorkEntryProcessor.markGroupTombstoneDeleted(loc));
                    }
                } else if (rawGroup instanceof GroupStateRecord) {
                    GroupStateRecord group = (GroupStateRecord) rawGroup;
                    if (group.getPhase() != GroupStateRecord.Phase.CLOSED_TOMBSTONE) {
                        groupStateMap.executeOnKey(
                                gKey, GroupStateEntryProcessor.closeToTombstone(safeNowMs));
                        group = (GroupStateRecord) groupStateMap.get(gKey);
                    }
                    if (group != null
                            && group.getPhase() == GroupStateRecord.Phase.CLOSED_TOMBSTONE) {
                        GroupStateEntryProcessor.Outcome delTomb =
                                (GroupStateEntryProcessor.Outcome)
                                        groupStateMap.executeOnKey(
                                                gKey,
                                                GroupStateEntryProcessor.deleteTombstone(
                                                        group.getVersion(),
                                                        safeNowMs,
                                                        clockSkewMarginMs));
                        if (delTomb == GroupStateEntryProcessor.Outcome.APPLIED
                                || delTomb == GroupStateEntryProcessor.Outcome.ABSENT) {
                            pipelineArchiveMap.executeOnKey(
                                    workKey,
                                    PipelineWorkEntryProcessor.markGroupTombstoneDeleted(loc));
                        } else if (delTomb
                                == GroupStateEntryProcessor.Outcome.DEADLINE_NOT_ELAPSED) {
                            earliestRetryMs =
                                    minPositive(
                                            earliestRetryMs,
                                            group.getMaxCreateDeadlineMs() + clockSkewMarginMs);
                        }
                    }
                }
            }
        }

        // Re-read latest work state and delete conditionally if fully settled.
        Object refreshedRaw = pipelineArchiveMap.get(workKey);
        if (!(refreshedRaw instanceof PipelineWorkRecord)) {
            return true;
        }
        PipelineWorkRecord refreshed = (PipelineWorkRecord) refreshedRaw;
        if (refreshed.isFullySettledForDeletion()) {
            PipelineWorkEntryProcessor.Outcome delOutcome =
                    (PipelineWorkEntryProcessor.Outcome)
                            pipelineArchiveMap.executeOnKey(
                                    workKey,
                                    PipelineWorkEntryProcessor.deleteIfSettled(
                                            refreshed.getVersion()));
            return delOutcome == PipelineWorkEntryProcessor.Outcome.APPLIED
                    || delOutcome == PipelineWorkEntryProcessor.Outcome.ABSENT;
        }
        if (earliestRetryMs > 0L) {
            pipelineArchiveMap.executeOnKey(
                    workKey, PipelineWorkEntryProcessor.deferNextDelete(earliestRetryMs));
        }
        return false;
    }

    /**
     * Marks a job run business-terminal, closes new dispatches, and freezes {@code T < B < W < H}.
     *
     * @param jobRunId job run ID
     * @param terminalJobStatus terminal job status name
     * @param terminalAtMs T (business terminal timestamp)
     * @param waitBudgetMs B - T
     * @param webWindowMs W - T (must exceed waitBudgetMs)
     * @param engineRetentionMs H - T (must exceed webWindowMs)
     * @param savepointId optional savepoint identifier
     * @return run update outcome
     */
    public RunArchiveEntryProcessor.Outcome markJobTerminal(
            String jobRunId,
            String terminalJobStatus,
            long terminalAtMs,
            long waitBudgetMs,
            long webWindowMs,
            long engineRetentionMs,
            String savepointId) {
        long b = terminalAtMs + waitBudgetMs;
        long w = terminalAtMs + webWindowMs;
        long h = terminalAtMs + engineRetentionMs;
        return runArchiveMap.executeOnKey(
                jobRunId,
                RunArchiveEntryProcessor.markTerminal(
                        terminalJobStatus, terminalAtMs, b, w, h, terminalAtMs, savepointId));
    }

    /**
     * Checks all expected pipeline histories against the fixed manifest and conditionally publishes
     * the single job-wide {@code jobCommitId} on {@code Run(jobRunId)}.
     *
     * <p>Independent of whether {@code Work} entries have already been deleted or are still waiting
     * in {@code CLEANUP_COMPACTED} for {@code maxD + clockSkewMarginMs}.
     *
     * @param jobRunId job run ID
     * @param nowMs deterministic current timestamp checked against H
     * @return updated {@link RunArchiveRecord} (with {@code READY} and {@code jobCommitId} if
     *     complete), or current record if still pending/expired
     */
    public RunArchiveRecord tryPublishJobCommit(String jobRunId, long nowMs) {
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null) {
            return null;
        }
        if (run.getStatus() == RunArchiveRecord.Status.READY
                || run.getStatus() == RunArchiveRecord.Status.EXPIRED) {
            return run;
        }
        if (run.getStatus() != RunArchiveRecord.Status.PENDING_COMMIT) {
            return run;
        }
        if (run.getEngineExpireAtMs() > 0L && nowMs >= run.getEngineExpireAtMs()) {
            expireRunIfNeeded(jobRunId, nowMs);
            return runArchiveMap.get(jobRunId);
        }

        List<Integer> expectedIds = new ArrayList<>(run.getExpectedPipelineIds());
        Collections.sort(expectedIds);
        List<String> commitParts = new ArrayList<>();
        commitParts.add("job");
        commitParts.add(jobRunId);
        commitParts.add(String.valueOf(run.getManifestVersion()));

        for (Integer pid : expectedIds) {
            Object raw = pipelineArchiveMap.get(new PipelineHistoryKey(jobRunId, pid));
            if (!(raw instanceof PipelineHistoryRecord)) {
                return run;
            }
            PipelineHistoryRecord history = (PipelineHistoryRecord) raw;
            if (history.getStatus() != PipelineHistoryRecord.Status.READY) {
                return run;
            }
            if (history.getManifestVersion() != run.getManifestVersion()) {
                return run;
            }
            commitParts.add(
                    pid
                            + ":"
                            + history.getPipelineCommitId()
                            + ":"
                            + history.getContentFingerprint());
        }

        String jobCommitId = computeCommitId(commitParts.toArray(new String[0]));
        RunArchiveEntryProcessor.Outcome outcome =
                runArchiveMap.executeOnKey(
                        jobRunId,
                        RunArchiveEntryProcessor.publishJobCommit(
                                run.getVersion(), jobCommitId, nowMs, run.getEngineExpireAtMs()));
        if (outcome == RunArchiveEntryProcessor.Outcome.EXPIRED) {
            expireRunIfNeeded(jobRunId, nowMs);
        }
        return runArchiveMap.get(jobRunId);
    }

    /**
     * Expires a run once {@code nowMs >= H}: stops external visibility and new publications on
     * {@code Run} first, then expires child {@code History} payloads while preserving independent
     * {@code SavepointBaselineRecord} entries untouched.
     *
     * @param jobRunId job run ID
     * @param nowMs deterministic current time
     * @return {@code true} if the run is now {@code EXPIRED}
     */
    public boolean expireRunIfNeeded(String jobRunId, long nowMs) {
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null) {
            return false;
        }
        if (run.getEngineExpireAtMs() <= 0L || nowMs < run.getEngineExpireAtMs()) {
            return false;
        }
        RunArchiveEntryProcessor.Outcome outcome =
                runArchiveMap.executeOnKey(
                        jobRunId, RunArchiveEntryProcessor.markExpired(nowMs, nowMs));
        if (outcome == RunArchiveEntryProcessor.Outcome.APPLIED
                || outcome == RunArchiveEntryProcessor.Outcome.ALREADY_APPLIED) {
            for (Integer pid : run.getExpectedPipelineIds()) {
                pipelineArchiveMap.executeOnKey(
                        new PipelineHistoryKey(jobRunId, pid),
                        PipelineHistoryEntryProcessor.markExpired());
            }
            return true;
        }
        return false;
    }

    /**
     * Stores an independent savepoint metrics baseline keyed by {@code (jobId, savepointId)}.
     *
     * @param jobId SeaTunnel job ID
     * @param sourceJobRunId originating job run ID
     * @param savepointId concrete savepoint identifier
     * @param baselineBlob compressed confirmed baseline counters
     * @param quality baseline quality
     * @param degradationReason optional degradation reason
     * @param nowMs creation timestamp
     * @param independentExpireAtMs independent retention deadline (0 = policy managed)
     * @return savepoint store outcome
     */
    public SavepointBaselineEntryProcessor.Outcome storeSavepointBaseline(
            long jobId,
            String sourceJobRunId,
            String savepointId,
            byte[] baselineBlob,
            MetricsQuality quality,
            String degradationReason,
            long nowMs,
            long independentExpireAtMs) {
        String key = SavepointBaselineRecord.buildKey(jobId, savepointId);
        return savepointBaselineMap.executeOnKey(
                key,
                SavepointBaselineEntryProcessor.storeBaseline(
                        jobId,
                        sourceJobRunId,
                        savepointId,
                        baselineBlob,
                        quality,
                        degradationReason,
                        nowMs,
                        independentExpireAtMs));
    }

    /**
     * Claims at-most-once inheritance of a specific savepoint baseline for a resuming run.
     *
     * @param jobId SeaTunnel job ID
     * @param savepointId concrete savepoint identifier
     * @param targetJobRunId resuming job run ID
     * @param nowMs deterministic current time
     * @return claim outcome paired with the baseline record if available to this run
     */
    public SavepointClaimResult claimSavepointBaseline(
            long jobId, String savepointId, String targetJobRunId, long nowMs) {
        String key = SavepointBaselineRecord.buildKey(jobId, savepointId);
        SavepointBaselineEntryProcessor.Outcome outcome =
                savepointBaselineMap.executeOnKey(
                        key,
                        SavepointBaselineEntryProcessor.claimInheritance(targetJobRunId, nowMs));
        if (outcome == SavepointBaselineEntryProcessor.Outcome.APPLIED
                || outcome == SavepointBaselineEntryProcessor.Outcome.ALREADY_APPLIED) {
            return new SavepointClaimResult(outcome, savepointBaselineMap.get(key));
        }
        return new SavepointClaimResult(outcome, null);
    }

    /**
     * Queries the authoritative archive status of a run for Web or legacy APIs.
     *
     * @param jobId SeaTunnel job ID
     * @param jobRunId job run ID
     * @param nowMs deterministic current time checked against H
     * @return status view ({@code PENDING / READY / EXPIRED / UNKNOWN})
     */
    public RunStatusView queryRunStatus(long jobId, String jobRunId, long nowMs) {
        if (jobRunId == null) {
            return new RunStatusView(QueryStatus.UNKNOWN, null, jobId, null, 0L, 0, 0L, 0L);
        }
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null || run.getJobId() != jobId) {
            return new RunStatusView(QueryStatus.UNKNOWN, jobRunId, jobId, null, 0L, 0, 0L, 0L);
        }
        if (run.getStatus() == RunArchiveRecord.Status.EXPIRED
                || (run.getEngineExpireAtMs() > 0L && nowMs >= run.getEngineExpireAtMs())) {
            return new RunStatusView(
                    QueryStatus.EXPIRED,
                    jobRunId,
                    jobId,
                    run.getJobCommitId(),
                    run.getManifestVersion(),
                    run.getExpectedPipelineIds().size(),
                    run.getWebDeadlineMs(),
                    run.getEngineExpireAtMs());
        }
        if (run.getStatus() == RunArchiveRecord.Status.READY) {
            return new RunStatusView(
                    QueryStatus.READY,
                    jobRunId,
                    jobId,
                    run.getJobCommitId(),
                    run.getManifestVersion(),
                    run.getExpectedPipelineIds().size(),
                    run.getWebDeadlineMs(),
                    run.getEngineExpireAtMs());
        }
        return new RunStatusView(
                QueryStatus.PENDING,
                jobRunId,
                jobId,
                null,
                run.getManifestVersion(),
                run.getExpectedPipelineIds().size(),
                run.getWebDeadlineMs(),
                run.getEngineExpireAtMs());
    }

    /**
     * Fetches one cursor-paginated slice of committed pipeline history records ordered by {@code
     * pipelineId ASC}, enforcing the fixed {@code expectedJobCommitId}, item limit, byte ceiling,
     * and {@code H} expiration boundary (crossing H mid-read returns {@code EXPIRED} with no half
     * page).
     *
     * @param jobRunId job run ID
     * @param expectedJobCommitId job commit ID obtained from {@link #queryRunStatus}
     * @param afterPipelineId exclusive lower bound cursor, or {@code null} for first page
     * @param maxItems maximum pipeline records in this page
     * @param maxBytes maximum cumulative payload bytes in this page
     * @param nowMs deterministic current time checked against H
     * @return paginated view
     */
    public HistoryPageView fetchPipelineHistoryPage(
            String jobRunId,
            String expectedJobCommitId,
            Integer afterPipelineId,
            int maxItems,
            int maxBytes,
            long nowMs) {
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null) {
            return new HistoryPageView(QueryStatus.UNKNOWN, null, null, null, false);
        }
        if (run.getStatus() == RunArchiveRecord.Status.EXPIRED
                || (run.getEngineExpireAtMs() > 0L && nowMs >= run.getEngineExpireAtMs())) {
            return new HistoryPageView(
                    QueryStatus.EXPIRED, run.getJobCommitId(), null, null, false);
        }
        if (run.getStatus() != RunArchiveRecord.Status.READY
                || !Objects.equals(run.getJobCommitId(), expectedJobCommitId)) {
            return new HistoryPageView(
                    QueryStatus.PENDING, run.getJobCommitId(), null, null, false);
        }

        int itemLimit = Math.max(1, maxItems);
        int byteLimit = Math.max(1024, maxBytes);
        List<Integer> expectedIds = new ArrayList<>(run.getExpectedPipelineIds());
        Collections.sort(expectedIds);

        List<PipelineHistoryRecord> page = new ArrayList<>();
        int accumulatedBytes = 0;
        boolean hasMore = false;
        Integer lastPid = afterPipelineId;

        for (Integer pid : expectedIds) {
            if (afterPipelineId != null && pid <= afterPipelineId) {
                continue;
            }
            Object raw = pipelineArchiveMap.get(new PipelineHistoryKey(jobRunId, pid));
            if (!(raw instanceof PipelineHistoryRecord)) {
                return new HistoryPageView(
                        QueryStatus.EXPIRED, run.getJobCommitId(), null, null, false);
            }
            PipelineHistoryRecord record = (PipelineHistoryRecord) raw;
            if (record.getStatus() == PipelineHistoryRecord.Status.EXPIRED) {
                return new HistoryPageView(
                        QueryStatus.EXPIRED, run.getJobCommitId(), null, null, false);
            }
            if (record.getStatus() != PipelineHistoryRecord.Status.READY
                    || record.getManifestVersion() != run.getManifestVersion()) {
                return new HistoryPageView(
                        QueryStatus.UNKNOWN, run.getJobCommitId(), null, null, false);
            }
            int payloadBytes = record.getPayloadBytes();
            if (!page.isEmpty()
                    && (page.size() >= itemLimit || accumulatedBytes + payloadBytes > byteLimit)) {
                hasMore = true;
                break;
            }
            page.add(record);
            accumulatedBytes += payloadBytes;
            lastPid = pid;
        }

        return new HistoryPageView(
                QueryStatus.READY, run.getJobCommitId(), page, hasMore ? lastPid : null, hasMore);
    }

    private PipelineHistoryRecord publishNeverDispatchedHistory(
            RunArchiveRecord run,
            PipelineHistoryKey historyKey,
            PipelineWorkKey workKey,
            PipelineWorkRecord work,
            String terminalPipelineStatus,
            long nowMs) {
        String reason = "NEVER_DISPATCHED";
        byte[] empty = new byte[0];
        String fp =
                TerminalMetricsSnapshotBuilder.computeFingerprint(
                        run.getJobRunId()
                                + ":"
                                + historyKey.getPipelineId()
                                + ":"
                                + run.getManifestVersion(),
                        MetricsQuality.NOT_APPLICABLE,
                        reason,
                        false,
                        0,
                        empty);
        String commitId =
                computeCommitId(
                        "pipeline",
                        run.getJobRunId(),
                        String.valueOf(historyKey.getPipelineId()),
                        String.valueOf(run.getManifestVersion()),
                        fp);
        pipelineArchiveMap.executeOnKey(
                historyKey,
                PipelineHistoryEntryProcessor.publishReady(
                        run.getManifestVersion(),
                        commitId,
                        MetricsQuality.NOT_APPLICABLE,
                        reason,
                        false,
                        0,
                        empty,
                        fp,
                        nowMs,
                        nowMs,
                        run.getEngineExpireAtMs()));
        PipelineHistoryRecord published =
                (PipelineHistoryRecord) pipelineArchiveMap.get(historyKey);
        if (published != null
                && published.getStatus() == PipelineHistoryRecord.Status.READY
                && work != null) {
            ensureWorkCompacted(
                    run.getJobRunId(),
                    historyKey.getPipelineId(),
                    terminalPipelineStatus,
                    published,
                    nowMs);
        }
        return published;
    }

    private PipelineHistoryRecord publishMissingHistory(
            RunArchiveRecord run,
            PipelineHistoryKey historyKey,
            String terminalPipelineStatus,
            String reason,
            long nowMs) {
        byte[] empty = new byte[0];
        String fp =
                TerminalMetricsSnapshotBuilder.computeFingerprint(
                        run.getJobRunId()
                                + ":"
                                + historyKey.getPipelineId()
                                + ":"
                                + run.getManifestVersion(),
                        MetricsQuality.MISSING,
                        reason,
                        false,
                        0,
                        empty);
        String commitId =
                computeCommitId(
                        "pipeline",
                        run.getJobRunId(),
                        String.valueOf(historyKey.getPipelineId()),
                        String.valueOf(run.getManifestVersion()),
                        fp);
        pipelineArchiveMap.executeOnKey(
                historyKey,
                PipelineHistoryEntryProcessor.publishReady(
                        run.getManifestVersion(),
                        commitId,
                        MetricsQuality.MISSING,
                        reason,
                        false,
                        0,
                        empty,
                        fp,
                        nowMs,
                        nowMs,
                        run.getEngineExpireAtMs()));
        return (PipelineHistoryRecord) pipelineArchiveMap.get(historyKey);
    }

    private void ensureWorkCompacted(
            String jobRunId,
            int pipelineId,
            String terminalPipelineStatus,
            PipelineHistoryRecord published,
            long nowMs) {
        PipelineWorkKey workKey = new PipelineWorkKey(jobRunId, pipelineId);
        Object rawWork = pipelineArchiveMap.get(workKey);
        if (!(rawWork instanceof PipelineWorkRecord)) {
            return;
        }
        PipelineWorkRecord work = (PipelineWorkRecord) rawWork;
        long maxD = 0L;
        for (Long d : work.getGroupMaxDeadlineMs().values()) {
            if (d != null && d > maxD) {
                maxD = d;
            }
        }
        long nextDeleteAt = maxD > 0L ? maxD + clockSkewMarginMs : nowMs;
        pipelineArchiveMap.executeOnKey(
                workKey,
                PipelineWorkEntryProcessor.compactForCleanup(
                        terminalPipelineStatus, published.getPipelineCommitId(), nextDeleteAt));
    }

    /**
     * Converts a committed {@link PipelineHistoryRecord} back into legacy {@link JobMetrics} so
     * existing REST/Web/Client callers reading {@code JobHistoryService.getJobMetrics(jobId)}
     * immediately observe accurate terminal and handover-accumulated counters with zero external
     * changes.
     *
     * @param history committed pipeline history record
     * @return decoded {@link JobMetrics}, or {@code null} when history is not READY or has no blob
     */
    public static JobMetrics toJobMetrics(PipelineHistoryRecord history) {
        if (history == null
                || history.getStatus() != PipelineHistoryRecord.Status.READY
                || history.getPayloadBytes() == 0) {
            return null;
        }
        return JobMetricsUtil.toJobMetrics(
                Collections.singletonList(RawJobMetrics.of(history.getCompressedMetricsBlob())));
    }

    /**
     * Merges two compressed metric blobs outside partition threads using these rules: additive
     * counters sum, queue gauges take max, and non-additive rate/latency metrics retain the newer
     * observation without cumulative inheritance.
     */
    static MergedBlob mergeAdditiveBlobs(
            byte[] baseBlob,
            MetricsQuality baseQuality,
            String baseReason,
            byte[] addedBlob,
            MetricsQuality addedQuality,
            String addedReason) {
        MetricsQuality combinedQuality = combineQuality(baseQuality, addedQuality);
        String combinedReason = appendReason(baseReason, addedReason);

        boolean baseEmpty = baseBlob == null || baseBlob.length == 0;
        boolean addedEmpty = addedBlob == null || addedBlob.length == 0;
        if (baseEmpty && addedEmpty) {
            return new MergedBlob(new byte[0], combinedQuality, combinedReason);
        }

        Map<String, DecodedMetric> merged = new LinkedHashMap<>();
        if (!baseEmpty) {
            extractInto(baseBlob, merged, false);
        }
        if (!addedEmpty) {
            extractInto(addedBlob, merged, true);
        }

        MetricsCompressor compressor = new MetricsCompressor();
        for (DecodedMetric metric : merged.values()) {
            if (metric.isDouble) {
                compressor.addDouble(metric.descriptor, metric.doubleValue);
            } else {
                compressor.addLong(metric.descriptor, metric.longValue);
            }
        }
        return new MergedBlob(compressor.getBlobAndReset(), combinedQuality, combinedReason);
    }

    private static void extractInto(
            byte[] blob, Map<String, DecodedMetric> target, boolean isIncoming) {
        MetricsCompressor.extractMetrics(
                blob,
                new MetricConsumer() {
                    @Override
                    public void consumeLong(MetricDescriptor descriptor, long value) {
                        String key = descriptorKey(descriptor);
                        DecodedMetric existing = target.get(key);
                        if (existing == null) {
                            target.put(key, new DecodedMetric(descriptor.copy(), value));
                            return;
                        }
                        if (isAdditiveMetric(descriptor.metric())) {
                            existing.longValue += value;
                            if (isIncoming) {
                                existing.descriptor = descriptor.copy();
                            }
                        } else if (isMaxMetric(descriptor.metric())) {
                            existing.longValue = Math.max(existing.longValue, value);
                            if (isIncoming) {
                                existing.descriptor = descriptor.copy();
                            }
                        } else if (isIncoming) {
                            existing.longValue = value;
                            existing.descriptor = descriptor.copy();
                        }
                    }

                    @Override
                    public void consumeDouble(MetricDescriptor descriptor, double value) {
                        String key = descriptorKey(descriptor);
                        DecodedMetric existing = target.get(key);
                        if (existing == null) {
                            target.put(key, new DecodedMetric(descriptor.copy(), value));
                        } else if (isIncoming) {
                            existing.doubleValue = value;
                            existing.descriptor = descriptor.copy();
                        }
                    }
                });
    }

    private static TruncatedBlob trimBlobToBudget(byte[] blob, int budget) {
        List<DecodedMetric> core = new ArrayList<>();
        List<DecodedMetric> detail = new ArrayList<>();
        MetricsCompressor.extractMetrics(
                blob,
                new MetricConsumer() {
                    @Override
                    public void consumeLong(MetricDescriptor descriptor, long value) {
                        DecodedMetric dm = new DecodedMetric(descriptor.copy(), value);
                        if (isAdditiveMetric(descriptor.metric())
                                || isMaxMetric(descriptor.metric())) {
                            core.add(dm);
                        } else {
                            detail.add(dm);
                        }
                    }

                    @Override
                    public void consumeDouble(MetricDescriptor descriptor, double value) {
                        detail.add(new DecodedMetric(descriptor.copy(), value));
                    }
                });
        byte[] coreBlob = encodeMetrics(core, core.size());
        if (coreBlob.length <= budget) {
            return new TruncatedBlob(coreBlob, detail.size());
        }
        int low = 0;
        int high = core.size();
        while (low < high) {
            int mid = (low + high + 1) >>> 1;
            if (encodeMetrics(core, mid).length <= budget) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        return new TruncatedBlob(encodeMetrics(core, low), detail.size() + (core.size() - low));
    }

    private static byte[] encodeMetrics(List<DecodedMetric> metrics, int count) {
        if (count <= 0) {
            return new byte[0];
        }
        MetricsCompressor compressor = new MetricsCompressor();
        for (int i = 0; i < count; i++) {
            DecodedMetric m = metrics.get(i);
            if (m.isDouble) {
                compressor.addDouble(m.descriptor, m.doubleValue);
            } else {
                compressor.addLong(m.descriptor, m.longValue);
            }
        }
        return compressor.getBlobAndReset();
    }

    private static MetricsQuality combineQuality(MetricsQuality left, MetricsQuality right) {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        if (left == right) {
            return left;
        }
        if (left == MetricsQuality.NOT_APPLICABLE) {
            return right;
        }
        if (right == MetricsQuality.NOT_APPLICABLE) {
            return left;
        }
        if (left == MetricsQuality.MISSING && right == MetricsQuality.MISSING) {
            return MetricsQuality.MISSING;
        }
        if (left == MetricsQuality.PARTIAL || right == MetricsQuality.PARTIAL) {
            return MetricsQuality.PARTIAL;
        }
        // Mixing COMPLETE with BACKUP or MISSING produces PARTIAL (mixed provenance or gap).
        return MetricsQuality.PARTIAL;
    }

    private static String descriptorKey(MetricDescriptor descriptor) {
        // Exclude node-specific MEMBER and ADDRESS tags so cross-worker 101->102 redeployments
        // accumulate onto the same logical task metric entry (matching JobMetrics.merge semantics).
        TreeMap<String, String> logicalTags = new TreeMap<>();
        for (int i = 0; i < descriptor.tagCount(); i++) {
            String tagName = descriptor.tag(i);
            if (!MetricTags.MEMBER.equals(tagName) && !MetricTags.ADDRESS.equals(tagName)) {
                logicalTags.put(tagName, descriptor.tagValue(i));
            }
        }
        StringBuilder sb = new StringBuilder();
        sb.append(descriptor.metric());
        if (descriptor.discriminator() != null || descriptor.discriminatorValue() != null) {
            sb.append('|')
                    .append(descriptor.discriminator())
                    .append('=')
                    .append(descriptor.discriminatorValue());
        }
        for (Map.Entry<String, String> entry : logicalTags.entrySet()) {
            sb.append('|').append(entry.getKey()).append('=').append(entry.getValue());
        }
        return sb.toString();
    }

    private static boolean isAdditiveMetric(String metricName) {
        if (metricName == null) {
            return false;
        }
        if (ADDITIVE_COUNTER_PREFIXES.contains(metricName)) {
            return true;
        }
        for (String prefix : ADDITIVE_COUNTER_PREFIXES) {
            if (metricName.startsWith(prefix + "#")) {
                return true;
            }
        }
        return false;
    }

    private static boolean isMaxMetric(String metricName) {
        if (metricName == null) {
            return false;
        }
        if (MAX_METRIC_PREFIXES.contains(metricName)) {
            return true;
        }
        for (String prefix : MAX_METRIC_PREFIXES) {
            if (metricName.startsWith(prefix + "#")) {
                return true;
            }
        }
        return false;
    }

    private static String appendReason(String existing, String addition) {
        if (addition == null || addition.isEmpty()) {
            return existing;
        }
        if (existing == null || existing.isEmpty()) {
            return addition;
        }
        if (existing.contains(addition)) {
            return existing;
        }
        return existing + ";" + addition;
    }

    private static long minPositive(long current, long candidate) {
        if (candidate <= 0L) {
            return current;
        }
        return current <= 0L ? candidate : Math.min(current, candidate);
    }

    private static String computeCommitId(String... parts) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (String part : parts) {
                if (part != null) {
                    digest.update(part.getBytes(StandardCharsets.UTF_8));
                }
                digest.update((byte) '|');
            }
            byte[] bytes = digest.digest();
            char[] hex = new char[bytes.length * 2];
            char[] digits = "0123456789abcdef".toCharArray();
            for (int i = 0; i < bytes.length; i++) {
                int v = bytes[i] & 0xFF;
                hex[i * 2] = digits[v >>> 4];
                hex[i * 2 + 1] = digits[v & 0x0F];
            }
            return new String(hex);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }

    static final class MergedBlob {
        final byte[] blob;
        final MetricsQuality quality;
        final String reason;

        MergedBlob(byte[] blob, MetricsQuality quality, String reason) {
            this.blob = blob;
            this.quality = quality;
            this.reason = reason;
        }
    }

    private static final class TruncatedBlob {
        final byte[] blob;
        final int omitted;

        private TruncatedBlob(byte[] blob, int omitted) {
            this.blob = blob;
            this.omitted = omitted;
        }
    }

    private static final class DecodedMetric {
        MetricDescriptor descriptor;
        final boolean isDouble;
        long longValue;
        double doubleValue;

        private DecodedMetric(MetricDescriptor descriptor, long value) {
            this.descriptor = descriptor;
            this.isDouble = false;
            this.longValue = value;
        }

        private DecodedMetric(MetricDescriptor descriptor, double value) {
            this.descriptor = descriptor;
            this.isDouble = true;
            this.doubleValue = value;
        }
    }
}
