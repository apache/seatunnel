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
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;

import com.hazelcast.internal.metrics.MetricConsumer;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicate;
import com.hazelcast.query.Predicates;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Single coordinator-side engine orchestrating run manifests, group state transitions, 101-to-102
 * predecessor handover, per-pipeline bounded history publication, wait-window enforcement, B-1
 * sequential receipt reclamation, B-2 delayed tombstone/work cleanup, unified multi-pipeline job
 * commit barriers, per-pipeline savepoint baseline inheritance, and bounded background sweeps.
 */
@Slf4j
public class MetricsArchiveCoordinator {

    /** Callback used to retire worker-local execution contexts and deployment claims. */
    @FunctionalInterface
    public interface WorkerContextCleaner {

        /**
         * Attempts to retire one specific worker execution context and close/free its deployment
         * claim.
         *
         * @param jobRunId owning job run ID
         * @param location task group location
         * @param attemptSeq attempt sequence of the execution
         * @param executionId execution ID of the attempt
         * @param targetMemberUuid expected worker member UUID
         * @param canFreeClaim {@code true} once {@code D + clockSkewMarginMs} has elapsed so the
         *     worker can remove the claim entry completely
         * @return {@code true} only when confirmed cleaned by the target worker or the target
         *     member UUID has permanently left the cluster, false on failure, null when the sweep
         *     budget ran out before the attempt
         */
        Boolean cleanWorkerExecution(
                String jobRunId,
                TaskGroupLocation location,
                int attemptSeq,
                long executionId,
                String targetMemberUuid,
                boolean canFreeClaim);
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

    /** Default wait window for an early-finished pipeline before sealing missing samples. */
    public static final long DEFAULT_PIPELINE_WAIT_BUDGET_MS = TimeUnit.SECONDS.toMillis(60);

    /** Extra retention after H before physically deleting expired Run/History markers. */
    public static final long DEFAULT_EXPIRED_MARKER_GRACE_MS = TimeUnit.MINUTES.toMillis(5);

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
    private final long defaultPipelineWaitBudgetMs;

    /** Master-local scan positions. Takeover restarts from the beginning without losing Work. */
    private String lastSweptRunId;

    private PipelineWorkRecord.Key lastSweptWorkKey;
    private String lastSweptSavepointKey;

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
                PipelineHistoryRecord.DEFAULT_MAX_HISTORY_BYTES,
                DEFAULT_PIPELINE_WAIT_BUDGET_MS);
    }

    public MetricsArchiveCoordinator(
            IMap<String, RunArchiveRecord> runArchiveMap,
            IMap<Object, Object> groupStateMap,
            IMap<Object, Object> pipelineArchiveMap,
            IMap<String, SavepointBaselineRecord> savepointBaselineMap,
            long clockSkewMarginMs,
            int maxPipelineHistoryBytes) {
        this(
                runArchiveMap,
                groupStateMap,
                pipelineArchiveMap,
                savepointBaselineMap,
                clockSkewMarginMs,
                maxPipelineHistoryBytes,
                DEFAULT_PIPELINE_WAIT_BUDGET_MS);
    }

    public MetricsArchiveCoordinator(
            IMap<String, RunArchiveRecord> runArchiveMap,
            IMap<Object, Object> groupStateMap,
            IMap<Object, Object> pipelineArchiveMap,
            IMap<String, SavepointBaselineRecord> savepointBaselineMap,
            long clockSkewMarginMs,
            int maxPipelineHistoryBytes,
            long defaultPipelineWaitBudgetMs) {
        this.runArchiveMap = runArchiveMap;
        this.groupStateMap = groupStateMap;
        this.pipelineArchiveMap = pipelineArchiveMap;
        this.savepointBaselineMap = savepointBaselineMap;
        this.clockSkewMarginMs = Math.max(0L, clockSkewMarginMs);
        this.maxPipelineHistoryBytes =
                maxPipelineHistoryBytes > 0
                        ? maxPipelineHistoryBytes
                        : PipelineHistoryRecord.DEFAULT_MAX_HISTORY_BYTES;
        this.defaultPipelineWaitBudgetMs = Math.max(0L, defaultPipelineWaitBudgetMs);
    }

    public GroupStateRecord getGroupState(String jobRunId, TaskGroupLocation location) {
        if (jobRunId == null || location == null || groupStateMap == null) {
            return null;
        }
        Object raw = groupStateMap.get(new GroupStateRecord.Key(jobRunId, location));
        return raw instanceof GroupStateRecord ? (GroupStateRecord) raw : null;
    }

    public PipelineWorkRecord getPipelineWork(String jobRunId, int pipelineId) {
        if (jobRunId == null || pipelineArchiveMap == null) {
            return null;
        }
        Object raw = pipelineArchiveMap.get(new PipelineWorkRecord.Key(jobRunId, pipelineId));
        return raw instanceof PipelineWorkRecord ? (PipelineWorkRecord) raw : null;
    }

    public RunArchiveRecord getRunArchive(String jobRunId) {
        if (jobRunId == null || runArchiveMap == null) {
            return null;
        }
        return runArchiveMap.get(jobRunId);
    }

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
                        new PipelineHistoryRecord.Key(jobRunId, pid),
                        PipelineHistoryEntryProcessor.precreatePending(
                                jobRunId, jobId, pid, manifestVersion));
            }
        }
        return outcome;
    }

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
                    new PipelineWorkRecord.Key(jobRunId, pipelineId),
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
     * Records an authorized attempt on {@code Work}, initializes {@code Group} (on first attempt),
     * and pre-creates {@code Receipt}. Pass {@code nowMs <= 0L} in production so partition primary
     * evaluates its own wall clock against deadline {@code D}.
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
        return authorizeAndPrepareAttempt(
                jobRunId,
                pipelineId,
                location,
                ownerEpoch,
                attemptSeq,
                executionId,
                targetMemberUuid,
                deadlineMs,
                nowMs,
                isFirstAttempt,
                null);
    }

    /** Records the attempt before deployment, using the observed Work version for a first retry. */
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
            boolean isFirstAttempt,
            PipelineWorkRecord previousWork) {
        long expectedVersion = previousWork == null ? 0L : previousWork.getVersion();
        long previousDeadline = previousWork == null ? 0L : previousWork.getMaxDeadlineMs(location);
        PipelineWorkEntryProcessor.Outcome workOutcome =
                (PipelineWorkEntryProcessor.Outcome)
                        pipelineArchiveMap.executeOnKey(
                                new PipelineWorkRecord.Key(jobRunId, pipelineId),
                                PipelineWorkEntryProcessor.recordAuthorizedAttempt(
                                        location,
                                        attemptSeq,
                                        executionId,
                                        deadlineMs,
                                        targetMemberUuid,
                                        expectedVersion));
        if (workOutcome != PipelineWorkEntryProcessor.Outcome.APPLIED
                && workOutcome != PipelineWorkEntryProcessor.Outcome.ALREADY_APPLIED) {
            return false;
        }
        if (isFirstAttempt) {
            GroupStateEntryProcessor.Outcome groupOutcome =
                    (GroupStateEntryProcessor.Outcome)
                            groupStateMap.executeOnKey(
                                    new GroupStateRecord.Key(jobRunId, location),
                                    GroupStateEntryProcessor.initAfterDeadline(
                                            ownerEpoch,
                                            attemptSeq,
                                            executionId,
                                            targetMemberUuid,
                                            deadlineMs,
                                            nowMs,
                                            previousDeadline,
                                            clockSkewMarginMs));
            if (groupOutcome != GroupStateEntryProcessor.Outcome.APPLIED
                    && groupOutcome != GroupStateEntryProcessor.Outcome.ALREADY_APPLIED) {
                return false;
            }
        }
        ExecutionReceiptEntryProcessor.InitResult receiptResult =
                (ExecutionReceiptEntryProcessor.InitResult)
                        groupStateMap.executeOnKey(
                                new ExecutionReceiptRecord.Key(jobRunId, location, attemptSeq),
                                ExecutionReceiptEntryProcessor.init(
                                        executionId, targetMemberUuid, deadlineMs, nowMs));
        return receiptResult == ExecutionReceiptEntryProcessor.InitResult.CREATED
                || receiptResult == ExecutionReceiptEntryProcessor.InitResult.ALREADY_EXISTS;
    }

    /** Checks durable absence. A dispatch could only have started after its Group was created. */
    public boolean canReauthorizeEmptyGroupAfterInitTimeout(
            String jobRunId,
            int pipelineId,
            TaskGroupLocation location,
            long safeNowMs,
            boolean clockTrusted) {
        if (!clockTrusted) {
            return false;
        }
        PipelineWorkRecord work = getPipelineWork(jobRunId, pipelineId);
        if (work == null) {
            return false;
        }
        int previousSeq = work.getMaxAttemptSeq(location);
        return previousSeq > 0
                && work.getReclaimCursor(location) == 1
                && groupStateMap.get(
                                new ExecutionReceiptRecord.Key(jobRunId, location, previousSeq))
                        == null
                && canReauthorizeEmptyGroupAfterInitTimeout(
                        jobRunId, pipelineId, location, safeNowMs, true, false, true);
    }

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
        Object rawGroup = groupStateMap.get(new GroupStateRecord.Key(jobRunId, location));
        if (rawGroup != null) {
            return false;
        }
        Object rawWork = pipelineArchiveMap.get(new PipelineWorkRecord.Key(jobRunId, pipelineId));
        if (!(rawWork instanceof PipelineWorkRecord)) {
            return false;
        }
        PipelineWorkRecord work = (PipelineWorkRecord) rawWork;
        if (work.isCreateEligibilityClosed() || work.getReclaimCursor(location) > 1) {
            return false;
        }
        long maxD = work.getMaxDeadlineMs(location);
        return maxD > 0L && safeNowMs >= maxD + clockSkewMarginMs;
    }

    /**
     * Performs an atomic 101-to-102 replacement with predecessor handover:
     *
     * <ol>
     *   <li>Registers replacement intent on {@code Group} first so failover always observes the
     *       pending transition.
     *   <li>Records the authorized attempt on {@code Work} (extending N and worker cleanup
     *       targets).
     *   <li>Seals predecessor receipt (preferring terminal sample over backup) and merges once.
     *   <li>Pre-creates successor receipt and commits {@code COMPLETE_REPLACE_HANDOVER}.
     *   <li>Immediately compacts predecessor receipt payload bytes to lightweight credentials.
     * </ol>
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
        GroupStateRecord.Key groupKey = new GroupStateRecord.Key(jobRunId, location);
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

        PipelineWorkEntryProcessor.Outcome workOutcome =
                (PipelineWorkEntryProcessor.Outcome)
                        pipelineArchiveMap.executeOnKey(
                                new PipelineWorkRecord.Key(jobRunId, pipelineId),
                                PipelineWorkEntryProcessor.recordAuthorizedAttempt(
                                        location,
                                        toAttemptSeq,
                                        toExecutionId,
                                        toDeadlineMs,
                                        toMemberUuid));
        if (workOutcome != PipelineWorkEntryProcessor.Outcome.APPLIED
                && workOutcome != PipelineWorkEntryProcessor.Outcome.ALREADY_APPLIED) {
            return false;
        }

        GroupStateRecord groupSnapshot = (GroupStateRecord) groupStateMap.get(groupKey);
        if (groupSnapshot == null) {
            return false;
        }
        if (groupSnapshot.getPhase() == GroupStateRecord.Phase.ACTIVE
                && groupSnapshot.getCurrentAttemptSeq() == toAttemptSeq
                && groupSnapshot.getCurrentExecutionId() == toExecutionId) {
            ExecutionReceiptEntryProcessor.InitResult ensureReceipt =
                    (ExecutionReceiptEntryProcessor.InitResult)
                            groupStateMap.executeOnKey(
                                    new ExecutionReceiptRecord.Key(
                                            jobRunId, location, toAttemptSeq),
                                    ExecutionReceiptEntryProcessor.init(
                                            toExecutionId, toMemberUuid, toDeadlineMs, nowMs));
            compactPredecessorReceiptPayload(jobRunId, location, fromAttemptSeq, fromExecutionId);
            return ensureReceipt == ExecutionReceiptEntryProcessor.InitResult.CREATED
                    || ensureReceipt == ExecutionReceiptEntryProcessor.InitResult.ALREADY_EXISTS;
        }

        long decisionTimeMs = nowMs > 0L ? nowMs : System.currentTimeMillis();
        ExecutionReceiptRecord sealedFrom =
                sealReceiptWithGroupBackup(
                        jobRunId,
                        location,
                        groupKey,
                        fromAttemptSeq,
                        fromExecutionId,
                        decisionTimeMs,
                        "predecessor_handover");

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

        ExecutionReceiptEntryProcessor.InitResult successorReceipt =
                (ExecutionReceiptEntryProcessor.InitResult)
                        groupStateMap.executeOnKey(
                                new ExecutionReceiptRecord.Key(jobRunId, location, toAttemptSeq),
                                ExecutionReceiptEntryProcessor.init(
                                        toExecutionId, toMemberUuid, toDeadlineMs, nowMs));
        boolean successorReady =
                successorReceipt == ExecutionReceiptEntryProcessor.InitResult.CREATED
                        || successorReceipt
                                == ExecutionReceiptEntryProcessor.InitResult.ALREADY_EXISTS;
        if (!successorReady
                && successorReceipt != ExecutionReceiptEntryProcessor.InitResult.EXPIRED_DEADLINE) {
            return false;
        }
        // An expired, never launched successor can still carry the predecessor base.
        // The caller may authorize a later execution, but cannot deploy this one without a receipt.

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
        boolean succeeded =
                handoverOutcome == GroupStateEntryProcessor.Outcome.APPLIED
                        || handoverOutcome == GroupStateEntryProcessor.Outcome.ALREADY_APPLIED;
        if (succeeded) {
            // Immediately compact predecessor payload body once successor base holds its counts.
            compactPredecessorReceiptPayload(jobRunId, location, fromAttemptSeq, fromExecutionId);
        }
        return succeeded && successorReady;
    }

    /** Replays the same replacement intent and keeps its original creation deadline. */
    public GroupStateRecord resumeReplacingGroup(
            String jobRunId, TaskGroupLocation location, GroupStateRecord group) {
        if (group == null || group.getPhase() != GroupStateRecord.Phase.REPLACING) {
            return group;
        }
        replaceGroupExecutionWithHandover(
                jobRunId,
                location.getPipelineId(),
                location,
                group.getOwnerEpoch(),
                group.getCurrentAttemptSeq(),
                group.getCurrentExecutionId(),
                group.getPendingReplaceToAttemptSeq(),
                group.getPendingReplaceToExecutionId(),
                group.getPendingReplaceTargetMemberUuid(),
                group.getPendingReplaceDeadlineMs(),
                0L);
        return getGroupState(jobRunId, location);
    }

    /** Marks a pipeline work item as requiring savepoint handover with its concrete savepointId. */
    public void markPipelineSavepointRequired(String jobRunId, int pipelineId, String savepointId) {
        if (jobRunId == null || pipelineArchiveMap == null) {
            return;
        }
        pipelineArchiveMap.executeOnKey(
                new PipelineWorkRecord.Key(jobRunId, pipelineId),
                PipelineWorkEntryProcessor.markSavepointRequired(savepointId));
    }

    /**
     * Record the exact storage owner before publication. The baseline inherits the marker even if
     * the coordinator changes between recording Work and handing over the counters.
     */
    public void markPipelineSavepointRequired(
            String runId, int pipelineId, String savepointId, String authority) {
        markPipelineSavepointRequired(runId, pipelineId, savepointId);
        if (authority == null || savepointBaselineMap == null || savepointId == null) {
            return;
        }
        try {
            PipelineWorkRecord work = getPipelineWork(runId, pipelineId);
            if (work != null && savepointId.equals(work.getSavepointId())) {
                long jobId = work.getJobId();
                savepointBaselineMap.executeOnKey(
                        SavepointBaselineRecord.buildKey(jobId, savepointId, pipelineId),
                        SavepointBaselineEntryProcessor.requestDisposal(
                                authority, jobId, runId, savepointId));
            }
        } catch (RuntimeException failure) {
            // The job terminal path retries this registration. Unknown local ownership retains
            // data.
            log.warn(
                    "Cannot record savepoint storage for run {} pipeline {}",
                    runId,
                    pipelineId,
                    failure);
        }
    }

    /** Persists a claimed savepoint baseline onto a resuming pipeline's work record. */
    public void attachInheritedSavepointBaseline(
            String jobRunId,
            long jobId,
            int pipelineId,
            long manifestVersion,
            Set<TaskGroupLocation> expectedGroups,
            SavepointBaselineRecord baseline) {
        if (jobRunId == null || baseline == null || pipelineArchiveMap == null) {
            return;
        }
        PipelineWorkRecord.Key workKey = new PipelineWorkRecord.Key(jobRunId, pipelineId);
        pipelineArchiveMap.executeOnKey(
                workKey,
                PipelineWorkEntryProcessor.createOrEnsure(
                        jobRunId,
                        jobId,
                        pipelineId,
                        manifestVersion,
                        expectedGroups,
                        false,
                        false));
        Object attached =
                pipelineArchiveMap.executeOnKey(
                        workKey,
                        PipelineWorkEntryProcessor.setInheritedBaseline(
                                baseline.getBaselineMetricsBlob(),
                                baseline.getQuality(),
                                baseline.getDegradationReason()));
        if (attached != PipelineWorkEntryProcessor.Outcome.APPLIED
                && attached != PipelineWorkEntryProcessor.Outcome.ALREADY_APPLIED) {
            throw new IllegalStateException(
                    "Unable to attach inherited savepoint baseline: " + attached);
        }
    }

    /**
     * Archives one pipeline respecting the wait window {@code B} and reconciling any unfinished
     * 101-to-102 replacement before sealing receipts.
     *
     * <p>If every active attempt already delivered its terminal sample, archives immediately. If
     * any active attempt is still {@code OPEN} without a terminal sample and {@code nowMs <
     * effectiveWaitDeadlineMs}, returns {@code null} (leaving {@code History} in {@code PENDING})
     * so legitimate late terminal samples are still accepted. Once the wait window elapses, seals
     * remaining open receipts using confirmed periodic backups or {@code MISSING}.
     */
    public PipelineHistoryRecord archivePipeline(
            String jobRunId, int pipelineId, String terminalPipelineStatus, long nowMs) {
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null
                || run.getStatus() == RunArchiveRecord.Status.EXPIRED
                || (run.getEngineExpireAtMs() > 0L && nowMs >= run.getEngineExpireAtMs())) {
            return null;
        }
        return settlePipeline(run, pipelineId, terminalPipelineStatus, nowMs, false);
    }

    /** An expired run can still settle its independent savepoint and cleanup obligations. */
    private PipelineHistoryRecord settlePipeline(
            RunArchiveRecord run,
            int pipelineId,
            String terminalPipelineStatus,
            long nowMs,
            boolean expired) {
        String jobRunId = run.getJobRunId();
        PipelineHistoryRecord.Key historyKey = new PipelineHistoryRecord.Key(jobRunId, pipelineId);
        PipelineWorkRecord.Key workKey = new PipelineWorkRecord.Key(jobRunId, pipelineId);
        PipelineWorkRecord work = getPipelineWork(jobRunId, pipelineId);
        Object rawHistory = pipelineArchiveMap.get(historyKey);
        PipelineHistoryRecord existing =
                rawHistory instanceof PipelineHistoryRecord
                        ? (PipelineHistoryRecord) rawHistory
                        : null;
        if (existing != null && existing.getStatus() == PipelineHistoryRecord.Status.READY) {
            finishPipelineWork(
                    run,
                    work,
                    terminalPipelineStatus,
                    existing.getPipelineCommitId(),
                    existing.getCompressedMetricsBlob(),
                    existing.getQuality(),
                    existing.getDegradationReason(),
                    nowMs);
            return existing;
        }
        if (expired
                && (work == null
                        || !work.isSavepointHandoverRequired()
                        || work.isSavepointHandoverDone())) {
            finishPipelineWork(run, work, terminalPipelineStatus, null, null, null, null, nowMs);
            return null;
        }
        if (!expired
                && (existing == null
                        || existing.getStatus() == PipelineHistoryRecord.Status.EXPIRED)) {
            return existing;
        }
        if (!expired
                && !run.isPipelineAuthorized(pipelineId)
                && (work == null || !work.isDispatchAuthorized())) {
            return publishNeverDispatchedHistory(
                    run, historyKey, work, terminalPipelineStatus, nowMs);
        }
        if (work == null) {
            return publishMissingHistory(
                    run, historyKey, "authorized_without_work_evidence", nowMs);
        }

        long effectiveWaitDeadlineMs = resolveEffectiveWaitDeadlineMs(run, workKey, work, nowMs);
        boolean waitWindowOpen =
                !expired && effectiveWaitDeadlineMs > 0L && nowMs < effectiveWaitDeadlineMs;

        List<TaskGroupLocation> sortedGroups = new ArrayList<>(work.getExpectedGroups());
        sortedGroups.sort(Comparator.comparingLong(TaskGroupLocation::getTaskGroupId));

        // Phase 1: Reconcile any unfinished replacement handovers and check whether any active
        // attempt is still waiting for a terminal sample within the wait window.
        Map<TaskGroupLocation, GroupArchivePlan> plans = new LinkedHashMap<>();
        for (TaskGroupLocation loc : sortedGroups) {
            GroupArchivePlan plan = buildGroupArchivePlan(jobRunId, loc, work, nowMs);
            if (waitWindowOpen && plan.hasPendingOpenSample) {
                // Keep History PENDING so late terminal samples arriving within B are accepted.
                return null;
            }
            plans.put(loc, plan);
        }

        // Phase 2: All samples are either present or wait window B has elapsed; seal & aggregate.
        MergedBlob aggregated = new MergedBlob(new byte[0], null, null);
        if (work.getInheritedBaselineBlob() != null && work.getInheritedBaselineBlob().length > 0) {
            aggregated =
                    mergeAdditiveBlobs(
                            aggregated.blob,
                            aggregated.quality,
                            aggregated.reason,
                            work.getInheritedBaselineBlob(),
                            work.getInheritedBaselineQuality(),
                            work.getInheritedBaselineReason());
        }

        long latestSampledAtMs = 0L;
        boolean anyTruncated = false;
        int totalOmitted = 0;

        for (TaskGroupLocation loc : sortedGroups) {
            GroupArchivePlan plan = plans.get(loc);
            GroupStateRecord.Key groupKey = new GroupStateRecord.Key(jobRunId, loc);

            if (plan.neverAttempted) {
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

            if (plan.predecessorBaseBlob != null) {
                aggregated =
                        mergeAdditiveBlobs(
                                aggregated.blob,
                                aggregated.quality,
                                aggregated.reason,
                                plan.predecessorBaseBlob,
                                plan.predecessorQuality,
                                plan.predecessorReason);
            }

            if (plan.receiptSeqsToInclude.isEmpty()) {
                aggregated =
                        mergeAdditiveBlobs(
                                aggregated.blob,
                                aggregated.quality,
                                aggregated.reason,
                                null,
                                MetricsQuality.MISSING,
                                "missing_receipt:" + loc.getTaskGroupId());
                continue;
            }

            for (Integer seq : plan.receiptSeqsToInclude) {
                ExecutionReceiptRecord.Key rKey =
                        new ExecutionReceiptRecord.Key(jobRunId, loc, seq);
                Object rawReceipt = groupStateMap.get(rKey);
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
                                    "missing_receipt:" + loc.getTaskGroupId() + ":" + seq);
                    continue;
                }
                if (receipt.getPhase() == ExecutionReceiptRecord.Phase.OPEN) {
                    receipt =
                            sealReceiptWithGroupBackup(
                                    jobRunId,
                                    loc,
                                    groupKey,
                                    seq,
                                    receipt.getExecutionId(),
                                    nowMs,
                                    "pipeline_archive_seal");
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
                    latestSampledAtMs =
                            Math.max(latestSampledAtMs, decidedSummary.getSampledAtMs());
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
        }

        // The receipt body may have been compacted after Phase 1 read the old base.
        // A changed handover invalidates the entire snapshot; never publish a mixed aggregate.
        for (Map.Entry<TaskGroupLocation, GroupArchivePlan> entry : plans.entrySet()) {
            if (!entry.getValue().matchesHandover(getGroupState(jobRunId, entry.getKey()))) {
                return null;
            }
        }

        MetricsQuality finalQuality =
                aggregated.quality == null ? MetricsQuality.NOT_APPLICABLE : aggregated.quality;
        byte[] finalBlob = aggregated.blob == null ? new byte[0] : aggregated.blob;
        String finalReason = aggregated.reason;
        if (finalBlob.length > maxPipelineHistoryBytes) {
            TruncatedBlob trimmed =
                    trimBlobToBudget(
                            finalBlob, maxPipelineHistoryBytes, run.getJobId(), pipelineId);
            if (trimmed.blob.length > maxPipelineHistoryBytes) {
                // Refuse a false total if even the canonical pipeline counters cannot fit.
                return null;
            }
            finalBlob = trimmed.blob;
            anyTruncated = true;
            totalOmitted += trimmed.omitted;
            finalReason = appendReason(finalReason, "history_budget_exceeded");
            if (finalQuality == MetricsQuality.COMPLETE) {
                finalQuality = MetricsQuality.PARTIAL;
            }
        }

        if (expired) {
            finishPipelineWork(
                    run,
                    work,
                    terminalPipelineStatus,
                    null,
                    finalBlob,
                    finalQuality,
                    finalReason,
                    nowMs);
            return null;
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

        finishPipelineWork(
                run,
                work,
                terminalPipelineStatus,
                published.getPipelineCommitId(),
                published.getCompressedMetricsBlob(),
                published.getQuality(),
                published.getDegradationReason(),
                nowMs);
        return published;
    }

    /** Completes the durable savepoint handover before discarding any archive input. */
    private void finishPipelineWork(
            RunArchiveRecord run,
            PipelineWorkRecord work,
            String pipelineStatus,
            String pipelineCommitId,
            byte[] blob,
            MetricsQuality quality,
            String reason,
            long nowMs) {
        if (work == null || work.getStage() == PipelineWorkRecord.Stage.CLEANUP_COMPACTED) {
            return;
        }
        String jobRunId = run.getJobRunId();
        PipelineWorkRecord.Key workKey = new PipelineWorkRecord.Key(jobRunId, work.getPipelineId());
        if (work.isSavepointHandoverRequired() && !work.isSavepointHandoverDone()) {
            String savepointId =
                    work.getSavepointId() != null ? work.getSavepointId() : run.getSavepointId();
            if (savepointId == null || blob == null) {
                return;
            }
            SavepointBaselineEntryProcessor.Outcome outcome =
                    storeSavepointBaseline(
                            run.getJobId(),
                            jobRunId,
                            savepointId,
                            work.getPipelineId(),
                            blob,
                            quality,
                            reason,
                            nowMs,
                            0L);
            if (outcome != SavepointBaselineEntryProcessor.Outcome.APPLIED
                    && outcome != SavepointBaselineEntryProcessor.Outcome.ALREADY_APPLIED) {
                return;
            }
            pipelineArchiveMap.executeOnKey(
                    workKey, PipelineWorkEntryProcessor.markSavepointHandoverDone());
        }

        for (TaskGroupLocation loc : work.getExpectedGroups()) {
            groupStateMap.executeOnKey(
                    new GroupStateRecord.Key(jobRunId, loc),
                    GroupStateEntryProcessor.closeToTombstone(nowMs));
        }
        compactPipelineWork(work, pipelineStatus, pipelineCommitId, nowMs);
    }

    /**
     * Executes one bounded B-1 + B-2 cleanup step for a compacted pipeline work item.
     *
     * <p>Every historical execution target (A-&gt;B-&gt;C) must be explicitly confirmed cleaned by
     * {@code workerCleaner} (passing {@code null} never marks targets cleaned).
     */
    public boolean reclaimPipelineWorkStep(
            String jobRunId,
            int pipelineId,
            long safeNowMs,
            boolean clockTrusted,
            int maxReceiptSteps,
            WorkerContextCleaner workerCleaner) {
        return reclaimPipelineWorkStep(
                jobRunId,
                pipelineId,
                safeNowMs,
                clockTrusted,
                maxReceiptSteps,
                workerCleaner,
                w -> true);
    }

    /** Keep Work retriable until all exact worker acknowledgements and the final bucket clear. */
    public boolean reclaimPipelineWorkStep(
            String jobRunId,
            int pipelineId,
            long safeNowMs,
            boolean clockTrusted,
            int maxReceiptSteps,
            WorkerContextCleaner workerCleaner,
            Function<PipelineWorkRecord, Boolean> clearBuckets) {
        PipelineWorkRecord.Key workKey = new PipelineWorkRecord.Key(jobRunId, pipelineId);
        Object rawWork = pipelineArchiveMap.get(workKey);
        if (rawWork == null) {
            return true;
        }
        if (!(rawWork instanceof PipelineWorkRecord)) {
            return false;
        }
        PipelineWorkRecord work = (PipelineWorkRecord) rawWork;
        if (work.getStage() != PipelineWorkRecord.Stage.CLEANUP_COMPACTED) {
            if (clockTrusted && workerCleaner != null && work.isPredecessorCleanupPending()) {
                reclaimPredecessors(workKey, work, safeNowMs, maxReceiptSteps, workerCleaner);
            }
            return false;
        }

        int budget = Math.max(1, maxReceiptSteps);
        int stepsUsed = 0;
        long earliestRetryMs = 0L;

        // Keep capacity for receipt progress even when some workers remain unreachable.
        int workerBudget = Math.max(1, budget / 2);
        Set<String> settledWorkers = new HashSet<>(work.getWorkerCleanedTargets());
        int confirmedContexts = settledWorkers.size();
        if (workerCleaner != null && clockTrusted) {
            for (Map.Entry<String, PipelineWorkRecord.WorkerCleanTarget> entry :
                    work.getWorkerCleanTargets().entrySet()) {
                String targetKey = entry.getKey();
                if (work.getWorkerCleanedTargets().contains(targetKey)) {
                    continue;
                }
                if (workerBudget-- <= 0) {
                    break;
                }
                PipelineWorkRecord.WorkerCleanTarget target = entry.getValue();
                long safeClaimThreshold = target.getCreateDeadlineMs() + clockSkewMarginMs;
                boolean canFreeClaim =
                        clockTrusted
                                && (target.getCreateDeadlineMs() <= 0L
                                        || safeNowMs >= safeClaimThreshold);
                Boolean cleaned =
                        workerCleaner.cleanWorkerExecution(
                                jobRunId,
                                target.getLocation(),
                                target.getAttemptSeq(),
                                target.getExecutionId(),
                                target.getMemberUuid(),
                                canFreeClaim);
                if (cleaned == null) {
                    // Only rotate attempted targets. The next sweep starts with this one.
                    break;
                }
                pipelineArchiveMap.executeOnKey(
                        workKey,
                        PipelineWorkEntryProcessor.recordWorkerCleanupAttempt(
                                targetKey, cleaned && canFreeClaim));
                if (cleaned) {
                    confirmedContexts++;
                }
                if (cleaned && canFreeClaim) {
                    settledWorkers.add(targetKey);
                }
                if (target.getCreateDeadlineMs() > 0L && !canFreeClaim) {
                    earliestRetryMs = minPositive(earliestRetryMs, safeClaimThreshold);
                }
            }
        }

        Set<TaskGroupLocation> workerCleanupPending = new HashSet<>();
        work.getWorkerCleanTargets()
                .forEach(
                        (key, target) -> {
                            if (!settledWorkers.contains(key)) {
                                workerCleanupPending.add(target.getLocation());
                            }
                        });
        for (TaskGroupLocation loc : work.getExpectedGroups()) {
            // 2. B-1 sequential receipt reclamation from cursor .. N.
            int cursor = work.getReclaimCursor(loc);
            int maxSeq = work.getMaxAttemptSeq(loc);
            long groupMaxD = work.getMaxDeadlineMs(loc);

            while (cursor <= maxSeq && stepsUsed < budget) {
                stepsUsed++;
                ExecutionReceiptRecord.Key rKey =
                        new ExecutionReceiptRecord.Key(jobRunId, loc, cursor);
                Object rawReceipt = groupStateMap.get(rKey);
                if (rawReceipt == null) {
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
                    receipt =
                            (ExecutionReceiptRecord)
                                    groupStateMap.executeOnKey(
                                            rKey,
                                            ExecutionReceiptEntryProcessor.seal(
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
                    if (receipt.getPhase() == ExecutionReceiptRecord.Phase.DECIDED) {
                        groupStateMap.executeOnKey(
                                rKey,
                                ExecutionReceiptEntryProcessor.delete(
                                        receipt.getExecutionId(),
                                        receipt.getVersion(),
                                        true,
                                        safeNowMs,
                                        clockSkewMarginMs));
                    }
                    earliestRetryMs = minPositive(earliestRetryMs, receiptSafeThreshold);
                    break;
                }
                ExecutionReceiptEntryProcessor.DeleteResult del =
                        (ExecutionReceiptEntryProcessor.DeleteResult)
                                groupStateMap.executeOnKey(
                                        rKey,
                                        ExecutionReceiptEntryProcessor.delete(
                                                receipt.getExecutionId(),
                                                receipt.getVersion(),
                                                false,
                                                safeNowMs,
                                                clockSkewMarginMs));
                if (del == ExecutionReceiptEntryProcessor.DeleteResult.DELETED
                        || del == ExecutionReceiptEntryProcessor.DeleteResult.ABSENT) {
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

            // 3. B-2 group tombstone physical deletion once receipts are settled & past maxD+skew.
            if (cursor > maxSeq
                    && !workerCleanupPending.contains(loc)
                    && !work.getGroupTombstoneDeleted().contains(loc)) {
                long groupSafeThreshold = groupMaxD + clockSkewMarginMs;
                if (!clockTrusted || (groupMaxD > 0L && safeNowMs < groupSafeThreshold)) {
                    if (groupMaxD > 0L) {
                        earliestRetryMs = minPositive(earliestRetryMs, groupSafeThreshold);
                    }
                    continue;
                }
                GroupStateRecord.Key gKey = new GroupStateRecord.Key(jobRunId, loc);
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

        Object refreshedRaw = pipelineArchiveMap.get(workKey);
        if (!(refreshedRaw instanceof PipelineWorkRecord)) {
            return true;
        }
        PipelineWorkRecord refreshed = (PipelineWorkRecord) refreshedRaw;
        if (refreshed.isFullySettledForDeletion()
                && (refreshed.isSavepointHandoverRequired() || clearBuckets.apply(refreshed))) {
            PipelineWorkEntryProcessor.Outcome delOutcome =
                    (PipelineWorkEntryProcessor.Outcome)
                            pipelineArchiveMap.executeOnKey(
                                    workKey,
                                    PipelineWorkEntryProcessor.deleteIfSettled(
                                            refreshed.getVersion()));
            return delOutcome == PipelineWorkEntryProcessor.Outcome.APPLIED
                    || delOutcome == PipelineWorkEntryProcessor.Outcome.ABSENT;
        }
        // A worker can confirm context removal before it may free its deployment claim. Keep
        // Work until the final pass, which also removes any in-flight report that landed late.
        if (clockTrusted
                && confirmedContexts == work.getWorkerCleanTargets().size()
                && !refreshed.isFullySettledForDeletion()
                && !refreshed.isSavepointHandoverRequired()
                && !clearBuckets.apply(refreshed)) {
            return false;
        }
        if (earliestRetryMs > 0L) {
            pipelineArchiveMap.executeOnKey(
                    workKey, PipelineWorkEntryProcessor.deferNextDelete(earliestRetryMs));
        }
        return false;
    }

    /**
     * Running pipelines retain the current attempt and the group. Only a completed handover proves
     * the old receipt has no contribution left to publish. If takeover interrupts deletion, the
     * exact target remains in Work until the cursor is advanced.
     */
    private void reclaimPredecessors(
            PipelineWorkRecord.Key key,
            PipelineWorkRecord work,
            long now,
            int budget,
            WorkerContextCleaner cleaner) {
        for (Map.Entry<String, PipelineWorkRecord.WorkerCleanTarget> entry :
                work.getWorkerCleanTargets().entrySet()) {
            PipelineWorkRecord.WorkerCleanTarget target = entry.getValue();
            TaskGroupLocation loc = target.getLocation();
            int seq = target.getAttemptSeq();
            if (seq != work.getReclaimCursor(loc)
                    || seq >= work.getMaxAttemptSeq(loc)
                    || now < target.getCreateDeadlineMs() + clockSkewMarginMs) {
                continue;
            }
            if (budget-- <= 0) {
                return;
            }
            String run = work.getJobRunId();
            GroupStateRecord group = getGroupState(run, loc);
            if (group == null
                    || group.getPhase() != GroupStateRecord.Phase.ACTIVE
                    || seq > group.getLastHandedOverAttemptSeq()
                    || seq >= group.getCurrentAttemptSeq()) {
                continue;
            }
            ExecutionReceiptRecord.Key receiptKey = new ExecutionReceiptRecord.Key(run, loc, seq);
            Object raw = groupStateMap.get(receiptKey);
            ExecutionReceiptRecord receipt =
                    raw instanceof ExecutionReceiptRecord ? (ExecutionReceiptRecord) raw : null;
            if (raw != null
                    && (receipt == null
                            || receipt.getExecutionId() != target.getExecutionId()
                            || receipt.getPhase() == ExecutionReceiptRecord.Phase.OPEN)) {
                continue;
            }
            Boolean cleaned =
                    cleaner.cleanWorkerExecution(
                            run, loc, seq, target.getExecutionId(), target.getMemberUuid(), true);
            if (cleaned == null) {
                return;
            }
            if (!cleaned) {
                pipelineArchiveMap.executeOnKey(
                        key,
                        PipelineWorkEntryProcessor.recordWorkerCleanupAttempt(
                                entry.getKey(), false));
                continue;
            }
            if (receipt != null) {
                Object result =
                        groupStateMap.executeOnKey(
                                receiptKey,
                                ExecutionReceiptEntryProcessor.delete(
                                        receipt.getExecutionId(),
                                        receipt.getVersion(),
                                        false,
                                        now,
                                        clockSkewMarginMs));
                if (result != ExecutionReceiptEntryProcessor.DeleteResult.DELETED
                        && result != ExecutionReceiptEntryProcessor.DeleteResult.ABSENT) {
                    continue;
                }
            }
            pipelineArchiveMap.executeOnKey(
                    key, PipelineWorkEntryProcessor.retirePredecessor(entry.getKey(), loc, seq));
        }

        // Sequence numbers are allocated before authorization. A rejected launch leaves no
        // target or receipt. Work CAS rejects late authorization racing this cursor step.
        Set<TaskGroupLocation> targeted = new HashSet<>();
        for (PipelineWorkRecord.WorkerCleanTarget target : work.getWorkerCleanTargets().values()) {
            if (target.getAttemptSeq() == work.getReclaimCursor(target.getLocation())) {
                targeted.add(target.getLocation());
            }
        }
        for (TaskGroupLocation loc : work.getExpectedGroups()) {
            int cursor = work.getReclaimCursor(loc);
            if (targeted.contains(loc)
                    || cursor >= work.getMaxAttemptSeq(loc)
                    || now < work.getMaxDeadlineMs(loc) + clockSkewMarginMs) {
                continue;
            }
            if (budget-- <= 0) {
                break;
            }
            GroupStateRecord group = getGroupState(work.getJobRunId(), loc);
            if (group != null
                    && group.getPhase() == GroupStateRecord.Phase.ACTIVE
                    && cursor <= group.getLastHandedOverAttemptSeq()
                    && cursor < group.getCurrentAttemptSeq()
                    && !groupStateMap.containsKey(
                            new ExecutionReceiptRecord.Key(work.getJobRunId(), loc, cursor))) {
                pipelineArchiveMap.executeOnKey(
                        key,
                        PipelineWorkEntryProcessor.skipUnissued(loc, cursor, work.getVersion()));
            }
        }
    }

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
            Object raw = pipelineArchiveMap.get(new PipelineHistoryRecord.Key(jobRunId, pid));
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
            PipelineWorkRecord work = getPipelineWork(jobRunId, pid);
            if (work != null
                    && work.isSavepointHandoverRequired()
                    && !work.isSavepointHandoverDone()) {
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
     * Builds the unified {@link JobMetrics} snapshot across all expected pipelines of a committed
     * ({@code READY}) run for atomic legacy {@code JobHistoryService} projection.
     */
    public JobMetrics buildFullJobMetricsForCommittedRun(
            String jobRunId, Map<String, MetricsQuality> qualities) {
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null || run.getStatus() != RunArchiveRecord.Status.READY) {
            return null;
        }
        JobMetrics combined = JobMetrics.empty();
        for (Integer pid : run.getExpectedPipelineIds()) {
            Object raw = pipelineArchiveMap.get(new PipelineHistoryRecord.Key(jobRunId, pid));
            if (!(raw instanceof PipelineHistoryRecord)) {
                return null;
            }
            PipelineHistoryRecord history = (PipelineHistoryRecord) raw;
            if (history.getStatus() != PipelineHistoryRecord.Status.READY
                    || history.getManifestVersion() != run.getManifestVersion()) {
                return null;
            }
            qualities.put(String.valueOf(pid), history.getQuality());
            combined = combined.merge(toJobMetrics(history));
        }
        RunArchiveRecord current = runArchiveMap.get(jobRunId);
        return current != null
                        && current.getStatus() == RunArchiveRecord.Status.READY
                        && Objects.equals(current.getJobCommitId(), run.getJobCommitId())
                ? combined
                : null;
    }

    /**
     * Expires a run once {@code nowMs >= H}: flips Run and child Histories to {@code EXPIRED}, then
     * marks {@code expiredCleanupDone = true} so subsequent sweeps do not re-process it until its
     * post-expiration physical deletion window elapses.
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
            boolean settled = true;
            for (Integer pid : run.getExpectedPipelineIds()) {
                settlePipeline(run, pid, run.getTerminalJobStatus(), nowMs, true);
                PipelineWorkRecord work = getPipelineWork(jobRunId, pid);
                if (work != null && work.getStage() != PipelineWorkRecord.Stage.CLEANUP_COMPACTED) {
                    settled = false;
                    continue;
                }
                pipelineArchiveMap.executeOnKey(
                        new PipelineHistoryRecord.Key(jobRunId, pid),
                        PipelineHistoryEntryProcessor.markExpired());
            }
            if (!settled) {
                return false;
            }
            long deleteAfterMs =
                    Math.max(run.getEngineExpireAtMs(), nowMs)
                            + clockSkewMarginMs
                            + DEFAULT_EXPIRED_MARKER_GRACE_MS;
            runArchiveMap.executeOnKey(
                    jobRunId, RunArchiveEntryProcessor.markExpiredCleanupDone(deleteAfterMs));
            return true;
        }
        return false;
    }

    /**
     * Physically deletes an already-expired Run and its expired History entries once the
     * anti-recreation grace window has elapsed and no child Work remains.
     */
    public boolean reclaimExpiredRunIfReady(String jobRunId, long nowMs) {
        return reclaimExpiredRunIfReady(jobRunId, nowMs, (id, run) -> {});
    }

    /** Retires the legacy owner before removing the last retryable record for this run. */
    public boolean reclaimExpiredRunIfReady(
            String jobRunId, long nowMs, BiConsumer<Long, String> releaseOwner) {
        RunArchiveRecord run = runArchiveMap.get(jobRunId);
        if (run == null
                || run.getStatus() != RunArchiveRecord.Status.EXPIRED
                || !run.isExpiredCleanupDone()
                || run.isCheckpointDisposalPending()) {
            return false;
        }
        if (run.getNextActionAtMs() > 0L && nowMs < run.getNextActionAtMs()) {
            return false;
        }
        for (Integer pid : run.getExpectedPipelineIds()) {
            if (pipelineArchiveMap.containsKey(new PipelineWorkRecord.Key(jobRunId, pid))) {
                return false;
            }
        }
        for (Integer pid : run.getExpectedPipelineIds()) {
            pipelineArchiveMap.executeOnKey(
                    new PipelineHistoryRecord.Key(jobRunId, pid),
                    PipelineHistoryEntryProcessor.deleteIfExpired());
        }
        if (wasTerminatedWithoutDispatch(run)) {
            Set<String> claims =
                    savepointBaselineMap.keySet(Predicates.equal("inheritedByJobRunId", jobRunId));
            for (String claim : claims) {
                savepointBaselineMap.executeOnKey(
                        claim, SavepointBaselineEntryProcessor.releaseUndispatchedClaim(jobRunId));
            }
        }
        releaseOwner.accept(run.getJobId(), jobRunId);
        RunArchiveEntryProcessor.Outcome del =
                runArchiveMap.executeOnKey(
                        jobRunId,
                        RunArchiveEntryProcessor.deleteIfExpired(run.getVersion(), nowMs));
        return del == RunArchiveEntryProcessor.Outcome.APPLIED
                || del == RunArchiveEntryProcessor.Outcome.ABSENT;
    }

    /**
     * Returns a bounded list of candidate run IDs needing background action without loading
     * already-cleaned expired runs that are not yet eligible for deletion.
     */
    @SuppressWarnings("unchecked")
    public List<String> listCandidateRunIdsForSweep(long nowMs, int limit) {
        if (runArchiveMap == null || limit <= 0) {
            return Collections.emptyList();
        }
        Predicate<String, RunArchiveRecord> predicate =
                Predicates.or(
                        Predicates.equal("undispatched", true),
                        Predicates.equal("checkpointDisposalPending", true),
                        Predicates.equal("status", RunArchiveRecord.Status.PENDING_COMMIT),
                        Predicates.and(
                                Predicates.equal("status", RunArchiveRecord.Status.READY),
                                Predicates.equal("legacyProjectionDone", false)),
                        Predicates.and(
                                Predicates.equal("status", RunArchiveRecord.Status.READY),
                                Predicates.lessEqual("engineExpireAtMs", nowMs),
                                Predicates.greaterThan("engineExpireAtMs", 0L)),
                        Predicates.and(
                                Predicates.equal("status", RunArchiveRecord.Status.EXPIRED),
                                Predicates.equal("expiredCleanupDone", false)),
                        Predicates.and(
                                Predicates.equal("status", RunArchiveRecord.Status.EXPIRED),
                                Predicates.equal("expiredCleanupDone", true),
                                Predicates.lessEqual("nextActionAtMs", nowMs)));
        if (lastSweptRunId != null) {
            predicate =
                    Predicates.and(predicate, Predicates.greaterThan("jobRunId", lastSweptRunId));
        }
        Comparator<Map.Entry<String, RunArchiveRecord>> byKey =
                (Comparator<Map.Entry<String, RunArchiveRecord>> & Serializable)
                        (left, right) -> left.getKey().compareTo(right.getKey());
        List<String> result =
                new ArrayList<>(
                        runArchiveMap.keySet(Predicates.pagingPredicate(predicate, byKey, limit)));
        Collections.sort(result);
        lastSweptRunId = result.size() < limit ? null : result.get(result.size() - 1);
        return result;
    }

    /**
     * Returns a bounded list of compacted {@link PipelineWorkRecord.Key} keys ready for cleanup
     * without deserializing or transferring any {@link PipelineHistoryRecord} payloads.
     */
    @SuppressWarnings("unchecked")
    public List<PipelineWorkRecord.Key> listCompactedWorkKeysForSweep(long nowMs, int limit) {
        if (pipelineArchiveMap == null || limit <= 0) {
            return Collections.emptyList();
        }
        Predicate<Object, Object> predicate =
                Predicates.and(
                        Predicates.instanceOf(PipelineWorkRecord.class),
                        Predicates.or(
                                Predicates.equal(
                                        "stage", PipelineWorkRecord.Stage.CLEANUP_COMPACTED),
                                Predicates.equal("predecessorCleanupPending", true)),
                        Predicates.lessEqual("nextDeleteAtMs", nowMs));
        if (lastSweptWorkKey != null) {
            predicate =
                    Predicates.and(
                            predicate,
                            Predicates.or(
                                    Predicates.greaterThan(
                                            "jobRunId", lastSweptWorkKey.getJobRunId()),
                                    Predicates.and(
                                            Predicates.equal(
                                                    "jobRunId", lastSweptWorkKey.getJobRunId()),
                                            Predicates.greaterThan(
                                                    "pipelineId",
                                                    lastSweptWorkKey.getPipelineId()))));
        }
        Comparator<Map.Entry<Object, Object>> byKey =
                (Comparator<Map.Entry<Object, Object>> & Serializable)
                        (left, right) ->
                                compareWorkKeys(
                                        (PipelineWorkRecord.Key) left.getKey(),
                                        (PipelineWorkRecord.Key) right.getKey());
        List<PipelineWorkRecord.Key> result = new ArrayList<>();
        for (Object key :
                pipelineArchiveMap.keySet(Predicates.pagingPredicate(predicate, byKey, limit))) {
            if (key instanceof PipelineWorkRecord.Key) {
                result.add((PipelineWorkRecord.Key) key);
            }
        }
        result.sort(MetricsArchiveCoordinator::compareWorkKeys);
        lastSweptWorkKey = result.size() < limit ? null : result.get(result.size() - 1);
        return result;
    }

    /** Override the page cursor when the RPC budget only covered a prefix of the page. */
    public void resumeWorkSweepAfter(PipelineWorkRecord.Key lastProcessed) {
        lastSweptWorkKey = lastProcessed;
    }

    private static int compareWorkKeys(PipelineWorkRecord.Key left, PipelineWorkRecord.Key right) {
        int runOrder = left.getJobRunId().compareTo(right.getJobRunId());
        return runOrder != 0
                ? runOrder
                : Integer.compare(left.getPipelineId(), right.getPipelineId());
    }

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

    public SavepointBaselineEntryProcessor.Outcome storeSavepointBaseline(
            long jobId,
            String sourceJobRunId,
            String savepointId,
            int pipelineId,
            byte[] baselineBlob,
            MetricsQuality quality,
            String degradationReason,
            long nowMs,
            long independentExpireAtMs) {
        String key = SavepointBaselineRecord.buildKey(jobId, savepointId, pipelineId);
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

    /** Persists exact checkpoint disposal obligations before running the storage delete. */
    public void requestSavepointBaselineDisposal(
            long jobId, Integer pipelineId, Set<String> checkpointIds, String authority) {
        if (savepointBaselineMap == null || authority == null) {
            return;
        }
        // A job-wide delete on a different master cannot establish local storage ownership.
        // Exact local markers are already independently swept, including after a failed delete.
        if (pipelineId == null && !"shared".equals(authority)) {
            return;
        }
        Set<String> keys = new HashSet<>();
        if (pipelineId != null && checkpointIds != null) {
            for (String checkpointId : checkpointIds) {
                keys.add(SavepointBaselineRecord.buildKey(jobId, "sp-" + checkpointId, pipelineId));
            }
        }
        Predicate<Object, Object> unpublished =
                Predicates.and(
                        Predicates.instanceOf(PipelineWorkRecord.class),
                        Predicates.equal("jobId", jobId),
                        Predicates.equal("savepointHandoverRequired", true),
                        Predicates.equal("savepointHandoverDone", false));
        if (pipelineId != null) {
            unpublished = Predicates.and(unpublished, Predicates.equal("pipelineId", pipelineId));
        }
        Set<Object> unpublishedKeys = pipelineArchiveMap.keySet(unpublished);
        if (pipelineId == null) {
            // A completed Work publishes the baseline before clearing its pending handover flag.
            keys.addAll(savepointBaselineMap.keySet(Predicates.equal("jobId", jobId)));
        }
        for (Object rawKey : unpublishedKeys) {
            PipelineWorkRecord.Key workKey = (PipelineWorkRecord.Key) rawKey;
            PipelineWorkRecord work =
                    getPipelineWork(workKey.getJobRunId(), workKey.getPipelineId());
            if (work == null || work.getSavepointId() == null) {
                continue;
            }
            String savepointId = work.getSavepointId();
            String key = SavepointBaselineRecord.buildKey(jobId, savepointId, work.getPipelineId());
            if (pipelineId == null || keys.contains(key)) {
                savepointBaselineMap.executeOnKey(
                        key,
                        SavepointBaselineEntryProcessor.requestDisposal(
                                authority, jobId, work.getJobRunId(), savepointId));
                keys.remove(key);
            }
        }
        for (String key : keys) {
            savepointBaselineMap.executeOnKey(
                    key,
                    SavepointBaselineEntryProcessor.requestDisposal(authority, jobId, null, null));
        }
    }

    /** Checks a bounded page of pending disposals on the same storage authority. */
    public void reclaimDisposedSavepointBaselines(
            String authority, CheckpointStorage storage, int limit) {
        if (savepointBaselineMap == null || storage == null || authority == null || limit < 1) {
            return;
        }
        Predicate<String, SavepointBaselineRecord> predicate =
                Predicates.equal("disposalAuthority", authority);
        if (lastSweptSavepointKey != null) {
            predicate =
                    Predicates.and(
                            predicate, Predicates.greaterThan("__key", lastSweptSavepointKey));
        }
        Comparator<Map.Entry<String, SavepointBaselineRecord>> byKey =
                (Comparator<Map.Entry<String, SavepointBaselineRecord>> & Serializable)
                        (left, right) -> left.getKey().compareTo(right.getKey());
        List<String> keys =
                new ArrayList<>(
                        savepointBaselineMap.keySet(
                                Predicates.pagingPredicate(predicate, byKey, limit)));
        Collections.sort(keys);
        lastSweptSavepointKey = keys.size() < limit ? null : keys.get(keys.size() - 1);
        for (String key : keys) {
            SavepointBaselineRecord saved = savepointBaselineMap.get(key);
            if (saved == null
                    || !authority.equals(saved.getDisposalAuthority())
                    || !saved.getSavepointId().startsWith("sp-")) {
                continue;
            }
            long jobId = saved.getJobId();
            String prefix = SavepointBaselineRecord.buildKey(jobId, saved.getSavepointId()) + ":p";
            if (!key.startsWith(prefix)) {
                continue;
            }
            String pipeline = key.substring(prefix.length());
            int pipelineId = Integer.parseInt(pipeline);
            PipelineWorkRecord source = getPipelineWork(saved.getSourceJobRunId(), pipelineId);
            if (source != null && !source.isSavepointHandoverDone()) {
                // A replayable source must inherit the disposal marker when it publishes.
                continue;
            }
            String inheritor = saved.getInheritedByJobRunId();
            if (inheritor != null) {
                PipelineWorkRecord target = getPipelineWork(inheritor, pipelineId);
                RunArchiveRecord targetRun = getRunArchive(inheritor);
                boolean attachedOrClosed =
                        target != null
                                && (target.getInheritedBaselineBlob() != null
                                        || target.getStage()
                                                == PipelineWorkRecord.Stage.CLEANUP_COMPACTED);
                boolean finished =
                        targetRun != null
                                && (targetRun.getStatus() == RunArchiveRecord.Status.READY
                                        || targetRun.getStatus()
                                                == RunArchiveRecord.Status.EXPIRED);
                if (!attachedOrClosed && !finished) {
                    // Leave the source until the already confirmed claim can be attached or closed.
                    continue;
                }
            }
            try {
                if (!storage.mayContainCheckpoint(
                        String.valueOf(jobId), pipeline, saved.getSavepointId().substring(3))) {
                    savepointBaselineMap.remove(key, saved);
                }
            } catch (CheckpointStorageException e) {
                log.warn("Unable to confirm savepoint disposal for metrics baseline {}", key, e);
            }
        }
    }

    public SavepointClaimResult claimSavepointBaseline(
            long jobId, String savepointId, String targetJobRunId, long nowMs) {
        return claimSavepointBaselineByKey(
                SavepointBaselineRecord.buildKey(jobId, savepointId), targetJobRunId, nowMs);
    }

    public SavepointClaimResult claimSavepointBaseline(
            long jobId, String savepointId, int pipelineId, String targetJobRunId, long nowMs) {
        return claimSavepointBaselineByKey(
                SavepointBaselineRecord.buildKey(jobId, savepointId, pipelineId),
                targetJobRunId,
                nowMs);
    }

    private SavepointClaimResult claimSavepointBaselineByKey(
            String key, String targetJobRunId, long nowMs) {
        SavepointBaselineEntryProcessor.Outcome outcome =
                savepointBaselineMap.executeOnKey(
                        key,
                        SavepointBaselineEntryProcessor.claimInheritance(targetJobRunId, nowMs));
        if (outcome == SavepointBaselineEntryProcessor.Outcome.ALREADY_CLAIMED_BY_OTHER) {
            SavepointBaselineRecord current = savepointBaselineMap.get(key);
            if (current != null && current.getInheritedByJobRunId() != null) {
                String holdingRunId = current.getInheritedByJobRunId();
                if (wasTerminatedWithoutDispatch(getRunArchive(holdingRunId))) {
                    savepointBaselineMap.executeOnKey(
                            key,
                            SavepointBaselineEntryProcessor.releaseUndispatchedClaim(holdingRunId));
                    outcome =
                            savepointBaselineMap.executeOnKey(
                                    key,
                                    SavepointBaselineEntryProcessor.claimInheritance(
                                            targetJobRunId, nowMs));
                }
            }
        }
        if (outcome == SavepointBaselineEntryProcessor.Outcome.APPLIED
                || outcome == SavepointBaselineEntryProcessor.Outcome.ALREADY_APPLIED) {
            SavepointBaselineRecord baseline = savepointBaselineMap.get(key);
            if (baseline == null) {
                throw new IllegalStateException("Claimed savepoint metrics could not be read");
            }
            return new SavepointClaimResult(outcome, baseline);
        }
        return new SavepointClaimResult(outcome, null);
    }

    /** Failure before resource assignment consumes no baseline. Never steal an authorized claim. */
    private static boolean wasTerminatedWithoutDispatch(RunArchiveRecord run) {
        return run != null
                && run.isDispatchClosed()
                && ("CANCELED".equals(run.getTerminalJobStatus())
                        || "FAILED".equals(run.getTerminalJobStatus()))
                && !run.getAuthorizedPipelines().containsValue(Boolean.TRUE);
    }

    /** Distinguishes a still-archiving Lite source from a checkpoint with no metrics baseline. */
    public boolean isSavepointBaselinePending(long jobId, int pipelineId, String savepointId) {
        Predicate<Object, Object> matchingWork =
                Predicates.and(
                        Predicates.instanceOf(PipelineWorkRecord.class),
                        Predicates.equal("jobId", jobId),
                        Predicates.equal("pipelineId", pipelineId),
                        Predicates.equal("savepointId", savepointId),
                        Predicates.equal("savepointHandoverRequired", true),
                        Predicates.equal("savepointHandoverDone", false));
        return !pipelineArchiveMap.keySet(Predicates.pagingPredicate(matchingWork, 1)).isEmpty();
    }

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
            Object raw = pipelineArchiveMap.get(new PipelineHistoryRecord.Key(jobRunId, pid));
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

    private long resolveEffectiveWaitDeadlineMs(
            RunArchiveRecord run,
            PipelineWorkRecord.Key workKey,
            PipelineWorkRecord work,
            long nowMs) {
        if (run.getWaitBudgetDeadlineMs() > 0L) {
            return run.getWaitBudgetDeadlineMs();
        }
        if (work.getWaitDeadlineMs() > 0L) {
            return work.getWaitDeadlineMs();
        }
        if (defaultPipelineWaitBudgetMs <= 0L) {
            return 0L;
        }
        long deadline = nowMs + defaultPipelineWaitBudgetMs;
        pipelineArchiveMap.executeOnKey(
                workKey, PipelineWorkEntryProcessor.setWaitDeadlineIfAbsent(deadline));
        Object refreshed = pipelineArchiveMap.get(workKey);
        if (refreshed instanceof PipelineWorkRecord) {
            return ((PipelineWorkRecord) refreshed).getWaitDeadlineMs();
        }
        return deadline;
    }

    /**
     * Reconciles Group live state (including interrupted 101->102 replacements) against Work's
     * upper bound so archival never skips an already-ACKed predecessor when a replacement was
     * interrupted by failover or force-stop.
     */
    private GroupArchivePlan buildGroupArchivePlan(
            String jobRunId, TaskGroupLocation loc, PipelineWorkRecord work, long nowMs) {
        int maxSeq = work.getMaxAttemptSeq(loc);
        GroupStateRecord.Key groupKey = new GroupStateRecord.Key(jobRunId, loc);
        Object rawGroup = groupStateMap.get(groupKey);
        GroupStateRecord group =
                rawGroup instanceof GroupStateRecord ? (GroupStateRecord) rawGroup : null;

        if (maxSeq <= 0 && (group == null || group.getCurrentAttemptSeq() <= 0)) {
            return GroupArchivePlan.neverAttempted();
        }

        byte[] baseBlob = group != null ? group.getPredecessorBaseBlob() : null;
        MetricsQuality baseQuality = group != null ? group.getPredecessorQuality() : null;
        String baseReason = group != null ? group.getPredecessorDegradationReason() : null;

        int startSeq;
        if (group != null && group.getCurrentAttemptSeq() > 0) {
            startSeq = group.getCurrentAttemptSeq();
        } else {
            startSeq = Math.max(1, maxSeq);
        }
        int endSeq = Math.max(startSeq, maxSeq);
        if (group != null
                && group.getPhase() == GroupStateRecord.Phase.REPLACING
                && group.getPendingReplaceToAttemptSeq() > endSeq) {
            endSeq = group.getPendingReplaceToAttemptSeq();
        }

        List<Integer> seqsToInclude = new ArrayList<>();
        boolean hasPendingOpenSample = false;

        for (int seq = startSeq; seq <= endSeq; seq++) {
            ExecutionReceiptRecord.Key rKey = new ExecutionReceiptRecord.Key(jobRunId, loc, seq);
            Object rawReceipt = groupStateMap.get(rKey);
            if (!(rawReceipt instanceof ExecutionReceiptRecord)) {
                // If seq == startSeq (active attempt) and receipt is missing, include seq so Phase
                // 2 reports MISSING; for a higher uncreated successor attempt (interrupted replace
                // before init), skip without discarding the predecessor's ACKed sample.
                if (seq == startSeq && seqsToInclude.isEmpty()) {
                    seqsToInclude.add(seq);
                }
                continue;
            }
            ExecutionReceiptRecord receipt = (ExecutionReceiptRecord) rawReceipt;
            seqsToInclude.add(seq);
            if (receipt.getPhase() == ExecutionReceiptRecord.Phase.OPEN
                    && receipt.getTerminalSummary() == null) {
                hasPendingOpenSample = true;
            }
        }

        return new GroupArchivePlan(
                false,
                baseBlob,
                baseQuality,
                baseReason,
                seqsToInclude,
                hasPendingOpenSample,
                group);
    }

    private ExecutionReceiptRecord sealReceiptWithGroupBackup(
            String jobRunId,
            TaskGroupLocation loc,
            GroupStateRecord.Key groupKey,
            int attemptSeq,
            long executionId,
            long nowMs,
            String note) {
        ExecutionReceiptRecord.Key rKey = new ExecutionReceiptRecord.Key(jobRunId, loc, attemptSeq);
        Object rawReceipt = groupStateMap.get(rKey);
        ExecutionReceiptRecord current =
                rawReceipt instanceof ExecutionReceiptRecord
                        ? (ExecutionReceiptRecord) rawReceipt
                        : null;
        TerminalMetricsSummary backupFallback = null;
        if (current != null && current.getTerminalSummary() == null) {
            groupStateMap.executeOnKey(
                    groupKey, GroupStateEntryProcessor.sealBackup(attemptSeq, executionId));
            Object rawGroup = groupStateMap.get(groupKey);
            if (rawGroup instanceof GroupStateRecord) {
                GroupStateRecord sealedGroup = (GroupStateRecord) rawGroup;
                if (sealedGroup.getCurrentAttemptSeq() == attemptSeq
                        && sealedGroup.getCurrentExecutionId() == executionId) {
                    backupFallback = sealedGroup.getLatestBackupSummary();
                }
            }
        }
        return (ExecutionReceiptRecord)
                groupStateMap.executeOnKey(
                        rKey,
                        ExecutionReceiptEntryProcessor.seal(
                                executionId, backupFallback, nowMs, note));
    }

    private void compactPredecessorReceiptPayload(
            String jobRunId, TaskGroupLocation loc, int fromAttemptSeq, long fromExecutionId) {
        ExecutionReceiptRecord.Key fromKey =
                new ExecutionReceiptRecord.Key(jobRunId, loc, fromAttemptSeq);
        Object raw = groupStateMap.get(fromKey);
        if (raw instanceof ExecutionReceiptRecord) {
            ExecutionReceiptRecord rec = (ExecutionReceiptRecord) raw;
            if (rec.getPhase() == ExecutionReceiptRecord.Phase.DECIDED) {
                groupStateMap.executeOnKey(
                        fromKey,
                        ExecutionReceiptEntryProcessor.delete(
                                fromExecutionId, rec.getVersion(), true, 0L, clockSkewMarginMs));
            }
        }
    }

    private PipelineHistoryRecord publishNeverDispatchedHistory(
            RunArchiveRecord run,
            PipelineHistoryRecord.Key historyKey,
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
            finishPipelineWork(
                    run,
                    work,
                    terminalPipelineStatus,
                    published.getPipelineCommitId(),
                    published.getCompressedMetricsBlob(),
                    published.getQuality(),
                    published.getDegradationReason(),
                    nowMs);
        }
        return published;
    }

    private PipelineHistoryRecord publishMissingHistory(
            RunArchiveRecord run, PipelineHistoryRecord.Key historyKey, String reason, long nowMs) {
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

    private void compactPipelineWork(
            PipelineWorkRecord work,
            String terminalPipelineStatus,
            String pipelineCommitId,
            long nowMs) {
        PipelineWorkRecord.Key workKey =
                new PipelineWorkRecord.Key(work.getJobRunId(), work.getPipelineId());
        // The next sweep can retire finished contexts and live counters. The receipt, claim
        // and tombstone checks in reclaimPipelineWorkStep still enforce each creation deadline.
        pipelineArchiveMap.executeOnKey(
                workKey,
                PipelineWorkEntryProcessor.compactForCleanup(
                        terminalPipelineStatus, pipelineCommitId, nowMs));
    }

    /**
     * The master, outside the worker RPC, validates each sample against the current execution.
     * Publish the observed delta before sealing so mixed-quality pipelines use the newest backup
     * for each group. The legacy observation includes the same predecessor and savepoint bases.
     */
    public List<RawJobMetrics> recordEndObservations(
            String run, Map<TaskGroupLocation, TerminalMetricsSummary> observations) {
        List<RawJobMetrics> result = new ArrayList<>();
        Map<Integer, Map<String, DecodedMetric>> inherited = new HashMap<>();
        for (Map.Entry<TaskGroupLocation, TerminalMetricsSummary> entry : observations.entrySet()) {
            TaskGroupLocation location = entry.getKey();
            try {
                TerminalMetricsSummary observation = entry.getValue();
                GroupStateRecord group = getGroupState(run, location);
                if (group == null
                        || group.getPhase() != GroupStateRecord.Phase.ACTIVE
                        || observation.getCompressedMetricsBlob().length == 0) {
                    continue;
                }
                int attempt = group.getCurrentAttemptSeq();
                long execution = group.getCurrentExecutionId();
                if (!TerminalMetricsSnapshotBuilder.buildSampleId(run, location, attempt, execution)
                        .equals(observation.getSampleId())) {
                    continue;
                }
                Object outcome =
                        groupStateMap.executeOnKey(
                                new GroupStateRecord.Key(run, location),
                                GroupStateEntryProcessor.updateBackup(
                                        attempt,
                                        execution,
                                        observation.getPublishSeq(),
                                        observation));
                if (outcome != GroupStateEntryProcessor.Outcome.APPLIED) {
                    continue;
                }
                MergedBlob merged =
                        mergeAdditiveBlobs(
                                group.getPredecessorBaseBlob(),
                                group.getPredecessorQuality(),
                                null,
                                observation.getCompressedMetricsBlob(),
                                observation.getQuality(),
                                null);
                int pid = location.getPipelineId();
                if (!inherited.containsKey(pid)) {
                    PipelineWorkRecord work = getPipelineWork(run, pid);
                    byte[] base = work == null ? null : work.getInheritedBaselineBlob();
                    Map<String, DecodedMetric> counters = null;
                    if (base != null && base.length > 0) {
                        counters = new LinkedHashMap<>();
                        extractInto(base, counters, false);
                    }
                    inherited.put(pid, counters);
                }
                if (inherited.get(pid) == null) {
                    result.add(RawJobMetrics.of(merged.blob));
                } else {
                    extractInto(merged.blob, inherited.get(pid), true);
                }
            } catch (RuntimeException failure) {
                // The normal receipt/periodic backup path is still valid. Do not interrupt
                // checkpoint notification or resource release for this pipeline.
                log.warn(
                        "Cannot refresh end observation for run {} group {}",
                        run,
                        location,
                        failure);
            }
        }
        for (Map<String, DecodedMetric> counters : inherited.values()) {
            if (counters != null) {
                result.add(
                        RawJobMetrics.of(
                                encodeMetrics(
                                        new ArrayList<>(counters.values()), counters.size())));
            }
        }
        return result;
    }

    /**
     * Combine observations of the same run with a sealed archive. The compact pipeline total
     * replaces its entire measurement family, since clients sum all returned task measurements. For
     * backup-only pipelines the later, scoped end-of-task observation takes precedence.
     */
    public static JobMetrics projectHistory(
            JobMetrics observed, JobMetrics archived, Map<String, MetricsQuality> qualities) {
        if (observed == null || observed.metrics().isEmpty()) {
            return archived;
        }
        if (archived == null || archived.metrics().isEmpty()) {
            return observed;
        }
        Map<String, List<Measurement>> result = new LinkedHashMap<>();
        Set<String> names = new HashSet<>(observed.metrics());
        names.addAll(archived.metrics());
        for (String name : names) {
            Set<String> totals = new HashSet<>();
            Map<Map<String, String>, Measurement> selected = new LinkedHashMap<>();
            for (Measurement current : archived.get(name)) {
                String pipeline = current.tag(MetricTags.PIPELINE_ID);
                if (pipeline != null
                        && current.tag(MetricTags.TASK_GROUP_ID) == null
                        && current.tag(MetricTags.TASK_ID) == null) {
                    totals.add(pipeline);
                }
                selected.put(logicalTags(current), current);
            }
            for (Measurement previous : observed.get(name)) {
                String pipeline = previous.tag(MetricTags.PIPELINE_ID);
                if (totals.contains(pipeline)) {
                    continue;
                }
                Map<String, String> key = logicalTags(previous);
                if (qualities.get(pipeline) == MetricsQuality.BACKUP) {
                    selected.put(key, previous);
                } else {
                    selected.putIfAbsent(key, previous);
                }
            }
            result.put(name, new ArrayList<>(selected.values()));
        }
        return JobMetrics.of(result);
    }

    private static Map<String, String> logicalTags(Measurement measurement) {
        Map<String, String> tags = new HashMap<>(measurement.getTags());
        tags.remove(MetricTags.MEMBER);
        tags.remove(MetricTags.ADDRESS);
        return tags;
    }

    public static JobMetrics toJobMetrics(PipelineHistoryRecord history) {
        if (history == null
                || history.getStatus() != PipelineHistoryRecord.Status.READY
                || history.getPayloadBytes() == 0) {
            return null;
        }
        return JobMetricsUtil.toJobMetrics(
                Collections.singletonList(RawJobMetrics.of(history.getCompressedMetricsBlob())));
    }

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

    private static TruncatedBlob trimBlobToBudget(
            byte[] blob, int budget, long jobId, int pipelineId) {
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
        // Preserve pipeline totals even if the same counters have thousands of table/task labels.
        Map<String, DecodedMetric> totals = new LinkedHashMap<>();
        for (DecodedMetric entry : core) {
            MetricDescriptor source = entry.descriptor;
            String name = source.metric();
            // Built-in totals use the exact metric names. A labelled detail with a suffixed
            // name can overlap its built-in total and must not be added a second time.
            if (!ADDITIVE_COUNTER_PREFIXES.contains(name) && !MAX_METRIC_PREFIXES.contains(name)) {
                continue;
            }
            DecodedMetric total = totals.get(name);
            if (total == null) {
                MetricDescriptor canonical =
                        source.copy().reset().withMetric(name).withUnit(source.unit());
                canonical.withTag(MetricTags.JOB_ID, String.valueOf(jobId));
                canonical.withTag(MetricTags.PIPELINE_ID, String.valueOf(pipelineId));
                totals.put(name, new DecodedMetric(canonical, entry.longValue));
            } else {
                total.longValue =
                        isMaxMetric(name)
                                ? Math.max(total.longValue, entry.longValue)
                                : total.longValue + entry.longValue;
            }
        }
        List<DecodedMetric> summary = new ArrayList<>(totals.values());
        return new TruncatedBlob(
                encodeMetrics(summary, summary.size()),
                detail.size() + core.size() - summary.size());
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
        return MetricsQuality.PARTIAL;
    }

    private static String descriptorKey(MetricDescriptor descriptor) {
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

    static boolean isAdditiveMetric(String metricName) {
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

    private static final class GroupArchivePlan {
        final boolean neverAttempted;
        final byte[] predecessorBaseBlob;
        final MetricsQuality predecessorQuality;
        final String predecessorReason;
        final List<Integer> receiptSeqsToInclude;
        final boolean hasPendingOpenSample;
        final int currentAttemptSeq;
        final int pendingAttemptSeq;
        final int handedOverAttemptSeq;

        private GroupArchivePlan(
                boolean neverAttempted,
                byte[] predecessorBaseBlob,
                MetricsQuality predecessorQuality,
                String predecessorReason,
                List<Integer> receiptSeqsToInclude,
                boolean hasPendingOpenSample,
                GroupStateRecord group) {
            this.currentAttemptSeq = group == null ? 0 : group.getCurrentAttemptSeq();
            this.pendingAttemptSeq = group == null ? 0 : group.getPendingReplaceToAttemptSeq();
            this.handedOverAttemptSeq = group == null ? 0 : group.getLastHandedOverAttemptSeq();
            this.neverAttempted = neverAttempted;
            this.predecessorBaseBlob = predecessorBaseBlob;
            this.predecessorQuality = predecessorQuality;
            this.predecessorReason = predecessorReason;
            this.receiptSeqsToInclude = receiptSeqsToInclude;
            this.hasPendingOpenSample = hasPendingOpenSample;
        }

        boolean matchesHandover(GroupStateRecord current) {
            return current == null
                    ? currentAttemptSeq == 0
                    : currentAttemptSeq == current.getCurrentAttemptSeq()
                            && pendingAttemptSeq == current.getPendingReplaceToAttemptSeq()
                            && handedOverAttemptSeq == current.getLastHandedOverAttemptSeq();
        }

        static GroupArchivePlan neverAttempted() {
            return new GroupArchivePlan(
                    true, null, null, null, Collections.emptyList(), false, null);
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
