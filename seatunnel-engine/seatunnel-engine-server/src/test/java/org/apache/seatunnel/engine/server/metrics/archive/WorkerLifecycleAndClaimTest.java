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
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.dag.physical.config.SourceConfig;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.flow.FlowLifeCycle;
import org.apache.seatunnel.engine.server.task.flow.SourceFlowLifeCycle;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.metrics.MetricConsumer;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import lombok.NonNull;

import java.io.IOException;
import java.net.URL;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests for worker-side deployment claim idempotency, bounded terminal snapshot freezing (including
 * coordinator tasks and true-zero vs not-applicable classification), and single-close before
 * metrics freeze on both normal and abnormal task exits.
 */
public class WorkerLifecycleAndClaimTest
        extends AbstractSeaTunnelServerTest<WorkerLifecycleAndClaimTest> {

    /** A member reset rotates claims without requiring the worker service to restart. */
    @Test
    public void testClaimRegistryUsesLiveMemberIncarnation() {
        AtomicReference<String> uuid = new AtomicReference<>("old");
        WorkerDeploymentClaimRegistry registry = new WorkerDeploymentClaimRegistry(uuid::get);
        TaskGroupLocation loc = new TaskGroupLocation(11L, 1, 1);
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.PROCEED,
                registry.tryClaim("run", loc, 1, 101L, "old").getAction());
        uuid.set("new");
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.MEMBER_MISMATCH,
                registry.tryClaim("run", loc, 1, 101L, "old").getAction());
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.PROCEED,
                registry.tryClaim("run", loc, 2, 102L, "new").getAction());
    }

    @Test
    public void testWorkerDeploymentClaimRegistryEnforcesAtMostOnceLaunch() {
        WorkerDeploymentClaimRegistry registry = new WorkerDeploymentClaimRegistry("member-local");
        TaskGroupLocation loc = new TaskGroupLocation(10L, 1, 1);

        // Wrong member UUID is rejected immediately.
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.MEMBER_MISMATCH,
                registry.tryClaim("run-1", loc, 1, 101L, "member-other").getAction());

        // First claim proceeds; concurrent duplicate sees IN_PROGRESS.
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.PROCEED,
                registry.tryClaim("run-1", loc, 1, 101L, "member-local").getAction());
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.IN_PROGRESS,
                registry.tryClaim("run-1", loc, 1, 101L, "member-local").getAction());

        // Recording deploy outcome caches the result for duplicate RPC retries.
        TaskDeployState deployOk = TaskDeployState.success();
        registry.recordDeployResult("run-1", loc, 1, 101L, deployOk);
        WorkerDeploymentClaimRegistry.ClaimDecision dup =
                registry.tryClaim("run-1", loc, 1, 101L, "member-local");
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.ALREADY_HANDLED, dup.getAction());
        Assertions.assertTrue(dup.getCachedResult().isSuccess());

        // Even after exit, delayed retries still return ALREADY_HANDLED instead of re-launching.
        registry.markExited("run-1", loc, 1, 101L);
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.ALREADY_HANDLED,
                registry.tryClaim("run-1", loc, 1, 101L, "member-local").getAction());

        // Next attemptSeq=2 is independent and proceeds cleanly.
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.PROCEED,
                registry.tryClaim("run-1", loc, 2, 102L, "member-local").getAction());

        // Closing claim without freeing prevents re-claim; freeing clears memory.
        registry.closeClaim("run-1", loc, 1, 101L, false);
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.CLOSED,
                registry.tryClaim("run-1", loc, 1, 101L, "member-local").getAction());
        registry.closeClaim("run-1", loc, 1, 101L, true);
        Assertions.assertEquals(1, registry.size());
    }

    @Test
    public void testSnapshotBuilderCapturesCoordinatorTasksDistinguishesZeroAndEnforcesBudget() {
        TaskGroupLocation loc = new TaskGroupLocation(20L, 1, 1);

        // 1. Task without any MetricsContext -> NOT_APPLICABLE.
        NoMetricTask noMetricTask = new NoMetricTask(1L);
        TaskGroupDefaultImpl noMetricGroup =
                new TaskGroupDefaultImpl(loc, "no-metric", Collections.singletonList(noMetricTask));
        TerminalMetricsSummary notApplicable =
                TerminalMetricsSnapshotBuilder.build(
                        "run-na", 1, 10L, noMetricGroup, null, 1L, 1000L, false, null, 65536);
        Assertions.assertEquals(MetricsQuality.NOT_APPLICABLE, notApplicable.getQuality());
        Assertions.assertEquals(64, notApplicable.getContentFingerprint().length());

        // 2. Task with MetricsContext reporting true zero -> COMPLETE (not MISSING/NOT_APPLICABLE).
        RecordingMetricTask zeroTask = new RecordingMetricTask(2L, 0L, 0, false, false, false);
        TaskGroupDefaultImpl zeroGroup =
                new TaskGroupDefaultImpl(loc, "zero", Collections.singletonList(zeroTask));
        TerminalMetricsSummary zeroSummary =
                TerminalMetricsSnapshotBuilder.build(
                        "run-zero", 1, 11L, zeroGroup, null, 2L, 1000L, false, null, 65536);
        Assertions.assertEquals(MetricsQuality.COMPLETE, zeroSummary.getQuality());
        Map<String, Long> zeroMetrics = decodeLongMetrics(zeroSummary.getCompressedMetricsBlob());
        Assertions.assertEquals(0L, zeroMetrics.get(MetricNames.SINK_WRITE_COUNT));

        // 3. Budget enforcement keeps core metrics ahead of optional detail metrics and degrades to
        // PARTIAL.
        RecordingMetricTask heavyTask = new RecordingMetricTask(3L, 987L, 120, false, false, false);
        CoordinatorMetricTask coordTask = new CoordinatorMetricTask(4L, 42L);
        TaskGroupDefaultImpl heavyGroup =
                new TaskGroupDefaultImpl(loc, "heavy", Arrays.asList(heavyTask, coordTask));

        // Full budget captures both SeaTunnel-style task metrics and CoordinatorTask dynamic
        // metrics.
        TerminalMetricsSummary fullSummary =
                TerminalMetricsSnapshotBuilder.build(
                        "run-heavy", 1, 12L, heavyGroup, null, 3L, 1000L, false, null, 65536);
        Assertions.assertEquals(MetricsQuality.COMPLETE, fullSummary.getQuality());
        Assertions.assertFalse(fullSummary.isTruncated());
        Map<String, Long> fullMetrics = decodeLongMetrics(fullSummary.getCompressedMetricsBlob());
        Assertions.assertEquals(987L, fullMetrics.get(MetricNames.SINK_WRITE_COUNT));
        Assertions.assertEquals(42L, fullMetrics.get("CoordinatorSplitCount"));

        // Tight budget triggers truncation, drops detail metrics first, preserves core count, and
        // stays within budget.
        int tightBudget = 300;
        TerminalMetricsSummary truncatedSummary =
                TerminalMetricsSnapshotBuilder.build(
                        "run-heavy", 1, 12L, heavyGroup, null, 4L, 1000L, false, null, tightBudget);
        Assertions.assertEquals(MetricsQuality.PARTIAL, truncatedSummary.getQuality());
        Assertions.assertTrue(truncatedSummary.isTruncated());
        Assertions.assertTrue(truncatedSummary.getOmittedMeasurementCount() > 0);
        Assertions.assertTrue(truncatedSummary.getCompressedMetricsBlob().length <= tightBudget);
        Map<String, Long> keptMetrics =
                decodeLongMetrics(truncatedSummary.getCompressedMetricsBlob());
        Assertions.assertEquals(987L, keptMetrics.get(MetricNames.SINK_WRITE_COUNT));
    }

    @Test
    public void testNormalExitDoesNotDoubleCloseAndAbnormalExitClosesBeforeFreeze()
            throws Exception {
        TaskExecutionService executionService = server.getTaskExecutionService();

        // Case A: Normal DONE exit (task already closed itself in call()) must not close twice.
        RecordingMetricTask normalTask = new RecordingMetricTask(101L, 500L, 0, false, false, true);
        TaskGroupLocation normalLoc = new TaskGroupLocation(3001L, 1, 1);
        TaskGroupDefaultImpl normalGroup =
                new TaskGroupDefaultImpl(
                        normalLoc, "normal-group", Collections.singletonList(normalTask));
        PassiveCompletableFuture<TaskExecutionState> normalFuture =
                deployWithRunIdentity(executionService, normalGroup, "run-normal", 1, 501L);
        TaskExecutionState normalState = normalFuture.get(15, TimeUnit.SECONDS);

        Assertions.assertEquals(ExecutionState.FINISHED, normalState.getExecutionState());
        Assertions.assertEquals("run-normal", normalState.getJobRunId());
        Assertions.assertEquals(1, normalState.getAttemptSeq());
        Assertions.assertEquals(Long.valueOf(501L), normalState.getExecutionId());
        Assertions.assertEquals(
                1, normalTask.getCloseCount(), "Normal DONE task must not be closed twice");
        Assertions.assertNotNull(normalState.getTerminalMetricsSummary());
        Assertions.assertEquals(
                MetricsQuality.COMPLETE, normalState.getTerminalMetricsSummary().getQuality());
        Assertions.assertEquals(
                500L,
                decodeLongMetrics(
                                normalState.getTerminalMetricsSummary().getCompressedMetricsBlob())
                        .get(MetricNames.SINK_WRITE_COUNT));

        // Case B: Abnormal exit throws in call(); close() flushes final 87 rows (900 -> 987) BEFORE
        // metrics freeze.
        RecordingMetricTask failingTask =
                new RecordingMetricTask(102L, 900L, 0, true, false, false);
        TaskGroupLocation failingLoc = new TaskGroupLocation(3002L, 1, 1);
        TaskGroupDefaultImpl failingGroup =
                new TaskGroupDefaultImpl(
                        failingLoc, "failing-group", Collections.singletonList(failingTask));
        PassiveCompletableFuture<TaskExecutionState> failingFuture =
                deployWithRunIdentity(executionService, failingGroup, "run-fail", 1, 502L);
        TaskExecutionState failingState = failingFuture.get(15, TimeUnit.SECONDS);

        Assertions.assertEquals(ExecutionState.FAILED, failingState.getExecutionState());
        Assertions.assertEquals(1, failingTask.getCloseCount());
        Assertions.assertTrue(failingState.getThrowableMsg().contains("simulated_call_failure"));
        Assertions.assertNotNull(failingState.getTerminalMetricsSummary());
        Assertions.assertEquals(
                MetricsQuality.COMPLETE, failingState.getTerminalMetricsSummary().getQuality());
        Assertions.assertEquals(
                987L,
                decodeLongMetrics(
                                failingState.getTerminalMetricsSummary().getCompressedMetricsBlob())
                        .get(MetricNames.SINK_WRITE_COUNT));

        // Case C: close() throws IOException -> degrades quality to PARTIAL while preserving
        // original call() error.
        RecordingMetricTask closeFailTask =
                new RecordingMetricTask(103L, 400L, 0, true, true, false);
        TaskGroupLocation closeFailLoc = new TaskGroupLocation(3003L, 1, 1);
        TaskGroupDefaultImpl closeFailGroup =
                new TaskGroupDefaultImpl(
                        closeFailLoc, "close-fail-group", Collections.singletonList(closeFailTask));
        PassiveCompletableFuture<TaskExecutionState> closeFailFuture =
                deployWithRunIdentity(executionService, closeFailGroup, "run-close-fail", 1, 503L);
        TaskExecutionState closeFailState = closeFailFuture.get(15, TimeUnit.SECONDS);

        Assertions.assertEquals(ExecutionState.FAILED, closeFailState.getExecutionState());
        Assertions.assertEquals(1, closeFailTask.getCloseCount());
        Assertions.assertTrue(closeFailState.getThrowableMsg().contains("simulated_call_failure"));
        Assertions.assertEquals(
                MetricsQuality.PARTIAL, closeFailState.getTerminalMetricsSummary().getQuality());
        Assertions.assertTrue(
                closeFailState
                        .getTerminalMetricsSummary()
                        .getDegradationReason()
                        .contains("task_close_failed"));
    }

    @Test
    public void testSeaTunnelTaskCloseFailureAvoidsDoubleCloseAndDegradesSwallowedIOException()
            throws Exception {
        TaskExecutionService executionService = server.getTaskExecutionService();

        // Case A: FlowLifeCycle.close() throws RuntimeException inside call() -> entered close once
        // and TaskExecutionService.completeTask must NOT invoke close() a second time, while
        // degrading quality to PARTIAL.
        TaskGroupLocation rtLoc = new TaskGroupLocation(3011L, 1, 1);
        FailingCloseSeaTunnelTask runtimeCloseTask =
                new FailingCloseSeaTunnelTask(3011L, new TaskLocation(rtLoc, 1L, 0), true, false);
        TaskGroupDefaultImpl rtGroup =
                new TaskGroupDefaultImpl(
                        rtLoc, "st-runtime-close", Collections.singletonList(runtimeCloseTask));
        TaskExecutionState rtState =
                deployWithRunIdentity(executionService, rtGroup, "run-st-rt", 1, 601L)
                        .get(15, TimeUnit.SECONDS);
        Assertions.assertEquals(ExecutionState.FAILED, rtState.getExecutionState());
        Assertions.assertEquals(
                1,
                runtimeCloseTask.getCycleCloseCount(),
                "SeaTunnelTask.close() throwing RuntimeException must never be closed twice");
        Assertions.assertEquals(
                MetricsQuality.PARTIAL, rtState.getTerminalMetricsSummary().getQuality());
        Assertions.assertTrue(
                rtState.getTerminalMetricsSummary()
                        .getDegradationReason()
                        .contains("task_close_failed"));

        // Case B: FlowLifeCycle.close() throws IOException (swallowed inside SeaTunnelTask.close)
        // -> closes once, reports failure detail, and MUST degrade quality to PARTIAL (not
        // COMPLETE).
        TaskGroupLocation ioLoc = new TaskGroupLocation(3012L, 1, 1);
        FailingCloseSeaTunnelTask ioCloseTask =
                new FailingCloseSeaTunnelTask(3012L, new TaskLocation(ioLoc, 2L, 0), false, true);
        TaskGroupDefaultImpl ioGroup =
                new TaskGroupDefaultImpl(
                        ioLoc, "st-io-close", Collections.singletonList(ioCloseTask));
        TaskExecutionState ioState =
                deployWithRunIdentity(executionService, ioGroup, "run-st-io", 1, 602L)
                        .get(15, TimeUnit.SECONDS);
        Assertions.assertEquals(ExecutionState.FINISHED, ioState.getExecutionState());
        Assertions.assertEquals(1, ioCloseTask.getCycleCloseCount());
        Assertions.assertNotNull(ioCloseTask.getCloseFailureDetail());
        Assertions.assertEquals(
                MetricsQuality.PARTIAL, ioState.getTerminalMetricsSummary().getQuality());
        Assertions.assertTrue(
                ioState.getTerminalMetricsSummary()
                        .getDegradationReason()
                        .contains("task_close_failed"));
    }

    @Test
    public void testNotifyCleanTaskGroupExecutionCleansFinishedContextAndFreesDeploymentClaim()
            throws Exception {
        TaskExecutionService executionService = server.getTaskExecutionService();
        WorkerDeploymentClaimRegistry registry = executionService.getDeploymentClaimRegistry();
        String localUuid = nodeEngine.getLocalMember().getUuid().toString();

        TaskGroupLocation loc = new TaskGroupLocation(3021L, 1, 1);
        RecordingMetricTask task = new RecordingMetricTask(201L, 123L, 0, false, false, true);
        TaskGroupDefaultImpl group =
                new TaskGroupDefaultImpl(loc, "clean-claim-group", Collections.singletonList(task));

        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.PROCEED,
                registry.tryClaim("run-clean-1", loc, 1, 701L, localUuid).getAction());
        registry.recordDeployResult("run-clean-1", loc, 1, 701L, TaskDeployState.success());

        TaskExecutionState finished =
                deployWithRunIdentity(executionService, group, "run-clean-1", 1, 701L)
                        .get(15, TimeUnit.SECONDS);
        Assertions.assertEquals(ExecutionState.FINISHED, finished.getExecutionState());

        executionService.notifyCleanTaskGroupContext(loc);
        Assertions.assertEquals(
                "run-clean-1", executionService.getExecutionContext(loc).getJobRunId());
        Assertions.assertTrue(
                executionService.notifyCleanTaskGroupExecution(loc, "old-run", 1, 700L, true));
        Assertions.assertEquals(701L, executionService.getExecutionContext(loc).getExecutionId());
        // Mismatched executionId must return true (nothing matching) without wiping active claim
        // for 701.
        Assertions.assertTrue(
                executionService.notifyCleanTaskGroupExecution(loc, "run-clean-1", 1, 701L, true));
        // After freeing claim with canFreeClaim=true, a fresh attempt with the same key would not
        // be retained in memory (registry does not leak unbounded entries).
        Assertions.assertEquals(
                WorkerDeploymentClaimRegistry.ClaimAction.PROCEED,
                registry.tryClaim("run-clean-1", loc, 1, 701L, localUuid).getAction());
        registry.closeClaim("run-clean-1", loc, 1, 701L, true);
    }

    private PassiveCompletableFuture<TaskExecutionState> deployWithRunIdentity(
            TaskExecutionService executionService,
            TaskGroupDefaultImpl group,
            String jobRunId,
            int attemptSeq,
            long executionId) {
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
        for (Task task : group.getTasks()) {
            classLoaders.put(task.getTaskID(), Thread.currentThread().getContextClassLoader());
            jars.put(task.getTaskID(), Collections.emptySet());
        }
        return executionService.deployLocalTask(
                executionId,
                group,
                classLoaders,
                jars,
                jobRunId,
                attemptSeq,
                "local-member",
                () -> {},
                err -> {});
    }

    private static Map<String, Long> decodeLongMetrics(byte[] blob) {
        Map<String, Long> result = new HashMap<>();
        if (blob == null || blob.length == 0) {
            return result;
        }
        MetricsCompressor.extractMetrics(
                blob,
                new MetricConsumer() {
                    @Override
                    public void consumeLong(MetricDescriptor descriptor, long value) {
                        result.put(descriptor.metric(), value);
                    }

                    @Override
                    public void consumeDouble(MetricDescriptor descriptor, double value) {
                        // Not needed for counter verification.
                    }
                });
        return result;
    }

    private static final class NoMetricTask implements Task {
        private final long taskId;

        private NoMetricTask(long taskId) {
            this.taskId = taskId;
        }

        @NonNull @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @NonNull @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext taskExecutionContext) {}

        @Override
        public void provideDynamicMetrics(
                MetricDescriptor descriptor, MetricsCollectionContext context) {}
    }

    private static final class CoordinatorMetricTask implements Task {
        private final long taskId;
        private final long splitCount;

        private CoordinatorMetricTask(long taskId, long splitCount) {
            this.taskId = taskId;
            this.splitCount = splitCount;
        }

        @NonNull @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @NonNull @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext taskExecutionContext) {}

        @Override
        public void provideDynamicMetrics(
                MetricDescriptor descriptor, MetricsCollectionContext context) {
            context.collect(
                    descriptor.copy(),
                    "CoordinatorSplitCount",
                    ProbeLevel.INFO,
                    ProbeUnit.COUNT,
                    splitCount);
        }
    }

    private static final class RecordingMetricTask implements Task {
        private final long taskId;
        private final long initialCount;
        private final int detailMetricCount;
        private final boolean failInCall;
        private final boolean failInClose;
        private final boolean closeInsideCallOnDone;
        private final SeaTunnelMetricsContext metricsContext = new SeaTunnelMetricsContext();
        private final AtomicInteger closeCount = new AtomicInteger(0);
        private final AtomicLong currentCount = new AtomicLong(0L);

        private RecordingMetricTask(
                long taskId,
                long initialCount,
                int detailMetricCount,
                boolean failInCall,
                boolean failInClose,
                boolean closeInsideCallOnDone) {
            this.taskId = taskId;
            this.initialCount = initialCount;
            this.detailMetricCount = detailMetricCount;
            this.failInCall = failInCall;
            this.failInClose = failInClose;
            this.closeInsideCallOnDone = closeInsideCallOnDone;
            this.currentCount.set(initialCount);
            this.metricsContext.counter(MetricNames.SINK_WRITE_COUNT).inc(initialCount);
        }

        @Override
        public boolean isThreadsShare() {
            return false;
        }

        @NonNull @Override
        public ProgressState call() throws Exception {
            if (failInCall) {
                throw new IllegalStateException("simulated_call_failure");
            }
            if (closeInsideCallOnDone) {
                close();
            }
            return ProgressState.DONE;
        }

        @Override
        public void close() throws IOException {
            closeCount.incrementAndGet();
            if (failInCall && !failInClose) {
                // Flush the final 87 records during close before metrics freeze.
                metricsContext.counter(MetricNames.SINK_WRITE_COUNT).inc(87L);
                currentCount.addAndGet(87L);
            }
            if (failInClose) {
                throw new IOException("simulated_close_failure");
            }
        }

        @NonNull @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public MetricsContext getMetricsContext() {
            return metricsContext;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext taskExecutionContext) {}

        @Override
        public void provideDynamicMetrics(
                MetricDescriptor descriptor, MetricsCollectionContext context) {
            metricsContext.provideDynamicMetrics(descriptor, context);
            for (int i = 0; i < detailMetricCount; i++) {
                context.collect(
                        descriptor.copy(),
                        "CustomDetailMetricWithLongTagName_" + i + "_extra_padding_payload",
                        ProbeLevel.INFO,
                        ProbeUnit.COUNT,
                        i + 1L);
            }
        }

        int getCloseCount() {
            return closeCount.get();
        }
    }

    private static final class FailingCloseSeaTunnelTask extends SeaTunnelTask {
        private final boolean throwRuntimeOnClose;
        private final boolean throwIOOnClose;
        private final AtomicInteger cycleCloseCount = new AtomicInteger(0);
        private final SeaTunnelMetricsContext localMetricsContext = new SeaTunnelMetricsContext();

        private FailingCloseSeaTunnelTask(
                long jobID,
                TaskLocation taskID,
                boolean throwRuntimeOnClose,
                boolean throwIOOnClose) {
            super(jobID, taskID, 0, null, Collections.emptyMap());
            this.throwRuntimeOnClose = throwRuntimeOnClose;
            this.throwIOOnClose = throwIOOnClose;
            this.localMetricsContext.counter(MetricNames.SINK_WRITE_COUNT).inc(321L);
        }

        @Override
        public boolean isThreadsShare() {
            return false;
        }

        @Override
        public void init() {
            this.allCycles =
                    Collections.singletonList(
                            new FlowLifeCycle() {
                                @Override
                                public void close() throws IOException {
                                    cycleCloseCount.incrementAndGet();
                                    if (throwRuntimeOnClose) {
                                        throw new IllegalStateException("cycle_runtime_close_err");
                                    }
                                    if (throwIOOnClose) {
                                        throw new IOException("cycle_io_close_err");
                                    }
                                }
                            });
        }

        @Override
        protected SourceFlowLifeCycle<?, ?> createSourceFlowLifeCycle(
                SourceAction<?, ?, ?> sourceAction,
                SourceConfig config,
                CompletableFuture<Void> completableFuture,
                MetricsContext metricsContext) {
            return null;
        }

        @Override
        protected void collect() {}

        @NonNull @Override
        public ProgressState call() throws Exception {
            if (throwIOOnClose) {
                try {
                    close();
                } catch (IOException ignored) {
                    // Simulate caller swallowing close IOException; closeFailureDetail must still
                    // degrade snapshot quality to PARTIAL.
                }
            } else {
                close();
            }
            return ProgressState.DONE;
        }

        @Override
        public SeaTunnelMetricsContext getMetricsContext() {
            return localMetricsContext;
        }

        @Override
        public void provideDynamicMetrics(
                MetricDescriptor descriptor, MetricsCollectionContext context) {
            localMetricsContext.provideDynamicMetrics(descriptor, context);
        }

        int getCycleCloseCount() {
            return cycleCloseCount.get();
        }
    }
}
