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

package org.apache.seatunnel.resource.process.allocation;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.lease.WorkerOwnership;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;
import org.apache.seatunnel.resource.process.worker.ipc.TaskIpcAdapter;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobAllocationTest {
    @Test
    void supersededActiveAndCallbackBatchesCannotDecideForTheReplacement() {
        WorkerOwnership ownership = mock(WorkerOwnership.class);
        try (TaskGroupReports reports = new TaskGroupReports(event -> {})) {
            JobAllocation job =
                    new JobAllocation(1, 0, reports, ownership, 512, IpcSettings.defaults());
            assertTrue(job.reserveSlot("shared"));
            TaskGroupDeployment old = job.claim(new TaskGroupDeployment(deployment(11), "shared"));
            old.dispatched = true;
            job.complete(old, TaskDeployState.success());
            TaskGroupDeployment next = new TaskGroupDeployment(deployment(12), "shared");
            when(ownership.renew(any()))
                    .thenAnswer(
                            call -> {
                                assertEquals(Set.of(old.claim), call.getArgument(0));
                                job.onStatus(
                                        old.id,
                                        new TaskExecutionState(old.group, ExecutionState.FINISHED));
                                return Map.of(old.claim, OwnershipStatus.OWNED);
                            })
                    .thenAnswer(
                            call -> {
                                assertEquals(Set.of(old.claim.forCallback()), call.getArgument(0));
                                job.claim(next);
                                next.dispatched = true;
                                job.complete(next, TaskDeployState.success());
                                return Map.of(old.claim.forCallback(), OwnershipStatus.REVOKED);
                            })
                    .thenReturn(Map.of(next.claim, OwnershipStatus.OWNED))
                    .thenReturn(Map.of(next.claim, OwnershipStatus.REVOKED));
            assertThrows(IllegalStateException.class, job::renewOwnership);
            assertFalse(job.isActive(old.group));
            assertThrows(IllegalStateException.class, job::renewOwnership);
            assertTrue(job.isActive(next.group));
            assertTrue(job.renewOwnership());
            assertFalse(job.renewOwnership());
        }
    }

    @Test
    void retainedReplyCannotCoverANewGroupEvenIfTheCallbackIsStillValid() {
        WorkerOwnership ownership = mock(WorkerOwnership.class);
        try (TaskGroupReports reports = new TaskGroupReports(event -> {})) {
            JobAllocation job =
                    new JobAllocation(1, 0, reports, ownership, 512, IpcSettings.defaults());
            assertTrue(job.reserveSlot("slot"));
            TaskGroupDeployment original =
                    job.claim(new TaskGroupDeployment(deployment(1), "slot"));
            original.dispatched = true;
            job.complete(original, TaskDeployState.success());
            job.onStatus(
                    original.id, new TaskExecutionState(original.group, ExecutionState.FINISHED));
            OwnershipClaim callback = original.claim.forCallback();
            when(ownership.renew(any()))
                    .thenReturn(Map.of(callback, OwnershipStatus.OWNED))
                    .thenAnswer(
                            call -> {
                                TaskGroupImmutableInformation info = deployment(2);
                                info.setTaskGroupLocation(new TaskGroupLocation(1, 1, 2));
                                job.claim(new TaskGroupDeployment(info, "slot")).dispatched = true;
                                return Map.of(callback, OwnershipStatus.OWNED);
                            });
            assertTrue(job.renewOwnership());
            assertFalse(job.isActive(original.group));
            assertThrows(IllegalStateException.class, job::renewOwnership);
        }
    }

    @Test
    void terminalReportSurvivesOverloadAndIsClearedOnlyAfterAcknowledgement() throws Exception {
        TaskGroupDeployment attempt = new TaskGroupDeployment(deployment(11), "grant");
        AtomicInteger calls = new AtomicInteger();
        BlockingQueue<TaskExecutionState> received = new LinkedBlockingQueue<>();
        CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        try (TaskGroupReports reports =
                new TaskGroupReports(
                        state -> {
                            if (calls.getAndIncrement() == 0) {
                                throw new RejectedExecutionException("invocation queue full");
                            }
                            received.add(state);
                            acknowledged.join();
                        })) {
            reports.publish(
                    attempt, new TaskExecutionState(attempt.group, ExecutionState.FINISHED));
            assertSame(attempt, reports.pending(attempt.group));
            assertEquals(0, calls.get());
            attempt.result.complete(TaskDeployState.success());
            TaskExecutionState terminal = received.poll(10, TimeUnit.SECONDS);
            assertNotNull(terminal);
            assertEquals(attempt.id, terminal.getExecutionId());
            assertSame(attempt, reports.pending(attempt.group));
            acknowledged.complete(null);
            await().atMost(5, TimeUnit.SECONDS).until(() -> reports.pending(attempt.group) == null);
            assertEquals(2, calls.get());
        } finally {
            acknowledged.complete(null);
        }
    }

    @Test
    void failedLaunchAndLateReportCannotClearAReplacementReceipt() {
        TaskGroupDeployment first = new TaskGroupDeployment(deployment(11), "old");
        TaskGroupDeployment next = new TaskGroupDeployment(deployment(12), "new");
        BlockingQueue<TaskExecutionState> received = new LinkedBlockingQueue<>();
        try (TaskGroupReports reports = new TaskGroupReports(received::add)) {
            TaskExecutionState failed = new TaskExecutionState(first.group, ExecutionState.FAILED);
            reports.publish(first, failed);
            reports.supersede(first.group);
            reports.publish(next, failed);
            first.result.complete(TaskDeployState.success());
            assertSame(next, reports.pending(first.group));
            next.result.complete(
                    TaskDeployState.failed(new IllegalStateException("launch failed")));
            assertNull(reports.pending(first.group));
            assertTrue(received.isEmpty());
        }
    }

    @Test
    void failedOrDuplicateDeploymentCannotKeepAReleasedSlotActive() throws Exception {
        JobAllocation job =
                new JobAllocation(
                        1L,
                        0,
                        new TaskGroupReports(state -> {}),
                        mock(WorkerOwnership.class),
                        512,
                        IpcSettings.defaults());
        assertTrue(job.reserveSlot("failed"));
        assertTrue(job.reserveSlot("active"));
        TaskGroupDeployment rejected = job.claim(new TaskGroupDeployment(deployment(11), "failed"));
        assertSame(rejected, job.claim(new TaskGroupDeployment(deployment(11), "failed")));
        job.complete(rejected, TaskDeployState.failed(new IllegalStateException("rejected")));
        TaskGroupDeployment next = job.claim(new TaskGroupDeployment(deployment(12), "active"));
        assertFalse(job.releaseSlot("failed"));
        assertFalse(job.releaseSlot("failed"));
        job.validate(next);
        assertTrue(job.releaseSlot("active"));
        assertFalse(job.isCurrent());
    }

    @Test
    void replacementIgnoresLateStatusAndMetricsFromThePreviousExecution() throws Exception {
        BlockingQueue<TaskExecutionState> events = new LinkedBlockingQueue<>();
        JobAllocation job =
                new JobAllocation(
                        1,
                        0,
                        new TaskGroupReports(events::add),
                        mock(WorkerOwnership.class),
                        512,
                        IpcSettings.defaults());
        assertTrue(job.reserveSlot("old"));
        assertTrue(job.reserveSlot("new"));
        TaskGroupDeployment first = job.claim(new TaskGroupDeployment(deployment(11), "old"));
        assertSame(first, job.claim(new TaskGroupDeployment(deployment(11), "old")));
        TaskGroupDeployment next = new TaskGroupDeployment(deployment(12), "new");
        assertThrows(IllegalStateException.class, () -> job.claim(next));

        // A fast task can finish before its deployment acknowledgement reaches the worker.
        TaskExecutionState finished = new TaskExecutionState(first.group, ExecutionState.FINISHED);
        job.onStatus(first.id, finished);
        assertTrue(events.isEmpty());
        job.complete(first, TaskDeployState.success());
        TaskExecutionState finishedReport = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(finishedReport);
        assertEquals(first.id, finishedReport.getExecutionId());
        assertEquals(finished.getExecutionState(), finishedReport.getExecutionState());
        assertSame(next, job.claim(next));
        job.complete(next, TaskDeployState.success());
        assertFalse(job.releaseSlot("old"));
        assertThrows(IllegalStateException.class, () -> job.validate(first));

        TaskLocation task = new TaskLocation(next.group, 1, 0);
        SeaTunnelMetricsContext current = mock(SeaTunnelMetricsContext.class);
        TaskMetricsReport finalReport =
                new TaskMetricsReport(
                        Map.of(task, current), Map.of(task, "new"), Map.of(next.group, next.id));
        job.onMetrics(finalReport, true);
        TaskMetricsReport delayed =
                new TaskMetricsReport(
                        Map.of(task, mock(SeaTunnelMetricsContext.class)),
                        Map.of(task, "delayed"),
                        Map.of(next.group, next.id));
        job.onMetrics(delayed, false);
        job.onMetrics(
                new TaskMetricsReport(
                        Map.of(task, mock(SeaTunnelMetricsContext.class)),
                        Map.of(task, "old"),
                        Map.of(first.group, first.id)),
                true);
        job.onStatus(first.id, new TaskExecutionState(first.group, ExecutionState.FAILED));
        Map<TaskLocation, SeaTunnelMetricsContext> collected = new HashMap<>();
        Map<TaskLocation, String> names = new HashMap<>();
        job.collectMetrics(collected, names);
        assertSame(current, collected.get(task));
        assertEquals("new", names.get(task));
        assertTrue(job.isActive(next.group));
        assertTrue(events.isEmpty());
        TaskExecutionState canceled = new TaskExecutionState(next.group, ExecutionState.CANCELED);
        job.onStatus(next.id, canceled);
        TaskExecutionState canceledReport = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(canceledReport);
        assertEquals(next.id, canceledReport.getExecutionId());
        assertEquals(canceled.getExecutionState(), canceledReport.getExecutionState());
        assertTrue(job.releaseSlot("new"));
    }

    @Test
    void lateCleanupOfFinishedAttemptCannotRemoveTheNewExecution() throws Exception {
        JobAllocation job =
                new JobAllocation(
                        1,
                        0,
                        new TaskGroupReports(event -> {}),
                        mock(WorkerOwnership.class),
                        512,
                        IpcSettings.defaults());
        TaskIpcAdapter adapter = mock(TaskIpcAdapter.class);
        job.connected(adapter);
        assertTrue(job.reserveSlot("old"));
        TaskGroupDeployment old = job.claim(new TaskGroupDeployment(deployment(11), "old"));
        job.complete(old, TaskDeployState.success());
        job.onStatus(old.id, new TaskExecutionState(old.group, ExecutionState.FINISHED));
        assertFalse(job.releaseSlot("old"));
        TaskGroupDeployment replacement = new TaskGroupDeployment(deployment(12), "new");
        // The new execution starts while the previous CLEAN is waiting for its reply.
        doAnswer(
                        call -> {
                            assertTrue(job.reserveSlot("new"));
                            job.claim(replacement);
                            job.complete(replacement, TaskDeployState.success());
                            return null;
                        })
                .when(adapter)
                .clean(old.group, old.id);
        assertFalse(job.clean(old.group));
        assertFalse(job.clean(old.group));
        assertFalse(job.releaseSlot("old"));
        assertTrue(job.isActive(replacement.group));
        job.validate(replacement);
        verify(adapter).clean(old.group, old.id);
        verify(adapter, never()).clean(replacement.group, replacement.id);
    }

    @Test
    void failingCleanupExpiresOnlyItsOwnLeaseAndPreservesTheWriterError() throws Exception {
        BlockingQueue<TaskExecutionState> reports = new LinkedBlockingQueue<>();
        JobAllocation job =
                new JobAllocation(
                        1,
                        0,
                        new TaskGroupReports(reports::add),
                        mock(WorkerOwnership.class),
                        512,
                        IpcSettings.defaults());
        assertTrue(job.reserveSlot("assigned"));
        TaskGroupDeployment attempt =
                job.claim(new TaskGroupDeployment(deployment(11), "assigned"));
        attempt.dispatched = true;
        job.complete(attempt, TaskDeployState.success());
        assertTrue(job.reserveSlot("enumerator"));
        TaskGroupImmutableInformation info = deployment(13);
        info.setTaskGroupLocation(new TaskGroupLocation(1, 1, 2));
        TaskGroupDeployment sibling = job.claim(new TaskGroupDeployment(info, "enumerator"));
        sibling.dispatched = true;
        job.complete(sibling, TaskDeployState.success());
        TaskExecutionState failure =
                new TaskExecutionState(attempt.group, ExecutionState.FAILING, "writer failed");
        job.onStatus(12, failure);
        assertFalse(
                attempt.cleanupExpired(System.nanoTime() + JobAllocation.CLEANUP_GRACE.toNanos()));
        attempt.beginCleanup(
                "writer failed", System.nanoTime() - JobAllocation.CLEANUP_GRACE.toNanos());
        job.onStatus(11, failure);
        assertTrue(reports.isEmpty());
        assertFalse(job.renewOwnership());
        job.exited(new IllegalStateException("process exited"));
        // The master can observe either group first. Both must carry the original failure.
        Map<TaskGroupLocation, String> failures = new HashMap<>();
        for (int i = 0; i < 2; i++) {
            TaskExecutionState terminal = reports.poll(5, TimeUnit.SECONDS);
            assertNotNull(terminal);
            assertEquals(ExecutionState.FAILED, terminal.getExecutionState());
            failures.put(terminal.getTaskGroupLocation(), terminal.getThrowableMsg());
        }
        assertEquals("writer failed", failures.get(attempt.group));
        String diagnostics = failures.get(sibling.group);
        assertNotNull(diagnostics);
        assertTrue(diagnostics.contains(attempt.group.toString()));
        assertTrue(diagnostics.contains("writer failed"));
        assertTrue(diagnostics.contains("process exited"));
    }

    @Test
    void revokedSlotRejectsAnInFlightDeploymentAndPreventsNewAssignments() throws Exception {
        JobAllocation job =
                new JobAllocation(
                        1,
                        0,
                        new TaskGroupReports(event -> {}),
                        mock(WorkerOwnership.class),
                        512,
                        IpcSettings.defaults());
        assertTrue(job.reserveSlot("active"));
        assertTrue(job.reserveSlot("reserved"));
        TaskGroupDeployment attempt = job.claim(new TaskGroupDeployment(deployment(11), "active"));
        job.validate(attempt);
        assertTrue(job.releaseSlot("active"));
        assertFalse(job.isCurrent());
        assertFalse(job.reserveSlot("late"));
        assertThrows(IllegalStateException.class, () -> job.validate(attempt));
        assertThrows(
                IllegalStateException.class,
                () -> job.claim(new TaskGroupDeployment(deployment(12), "reserved")));
        assertFalse(job.exited(new IllegalStateException("slot revoked")));
        assertTrue(job.releaseSlot("reserved"));
    }

    private static TaskGroupImmutableInformation deployment(long executionId) {
        TaskGroupImmutableInformation info = new TaskGroupImmutableInformation();
        info.setJobId(1);
        info.setExecutionId(executionId);
        info.setTaskGroupLocation(new TaskGroupLocation(1, 1, 1));
        return info;
    }
}
