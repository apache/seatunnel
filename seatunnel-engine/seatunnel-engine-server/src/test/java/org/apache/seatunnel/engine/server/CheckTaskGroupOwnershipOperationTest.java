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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.process.lease.JobProcessOwnershipBatcher;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OWNED;
import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.RETRYABLE;
import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.REVOKED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckTaskGroupOwnershipOperationTest {

    private static OwnershipClaim claim(long job, int pipeline, long group) {
        return new OwnershipClaim(
                new TaskGroupLocation(job, pipeline, group),
                "grant-" + group,
                group,
                new JobRunIdentity(job, new UUID(0, job)),
                new UUID(1, job),
                false);
    }

    @Test
    void batchesPerPipelineAndSerializesCompactly() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        Address worker = new Address("127.0.0.1", 5801);
        OwnershipClaim g1 = claim(10L, 1, 1L);
        OwnershipClaim g2 = g1.forCallback();
        OwnershipClaim g3 = claim(10L, 2, 1L);
        OwnershipClaim missingJob = claim(99L, 1, 1L);

        CheckTaskGroupOwnershipOperation original =
                new CheckTaskGroupOwnershipOperation(List.of(g1, g2, g3, missingJob));
        Data data = serializer.toData(original);
        CheckTaskGroupOwnershipOperation op = serializer.toObject(data);

        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        JobMaster jobMaster = Mockito.mock(JobMaster.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.currentMasterActivation()).thenReturn(UUID.randomUUID());
        when(coordinator.isJobRestoreInProgress()).thenReturn(false);
        when(coordinator.getJobMaster(10L)).thenReturn(jobMaster);
        when(coordinator.getJobMaster(99L)).thenReturn(null);
        when(jobMaster.checkTaskGroupOwnership(eq(1), any(), eq(worker)))
                .thenReturn(Map.of(g1, OWNED));
        when(jobMaster.checkTaskGroupOwnership(eq(2), any(), eq(worker)))
                .thenReturn(Map.of(g3, OWNED));

        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.run();

        assertArrayEquals(new byte[] {OWNED, REVOKED, OWNED, REVOKED}, (byte[]) op.getResponse());
        // Exactly one lookup per pipeline even though pipeline 1 had two groups.
        verify(jobMaster, times(1)).checkTaskGroupOwnership(eq(1), any(), eq(worker));
        verify(jobMaster, times(1)).checkTaskGroupOwnership(eq(2), any(), eq(worker));
        verify(coordinator, times(1)).getJobMaster(10L);
        verify(coordinator, times(1)).getJobMaster(99L);
    }

    @Test
    void restoreFinishingBetweenLookupAndDecisionCannotRevokeAHealthyChild() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        OwnershipClaim group = claim(71L, 1, 1L);
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.currentMasterActivation()).thenReturn(UUID.randomUUID());
        AtomicBoolean restoring = new AtomicBoolean(true);
        when(coordinator.isJobRestoreInProgress()).thenAnswer(call -> restoring.get());
        when(coordinator.getJobMaster(71L))
                .thenAnswer(
                        call -> {
                            // The lookup missed the job just before recovery published it and
                            // finished.
                            restoring.set(false);
                            return null;
                        });
        CheckTaskGroupOwnershipOperation op = new CheckTaskGroupOwnershipOperation(List.of(group));
        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.run();
        assertFalse(restoring.get());
        assertArrayEquals(new byte[] {RETRYABLE}, (byte[]) op.getResponse());
    }

    @Test
    void returnsRetryableDuringMasterRecoveryAndRevokedAfterwards() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        OwnershipClaim restoringJob = claim(50L, 1, 1L);
        OwnershipClaim revokedJob = claim(60L, 1, 1L);

        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        JobMaster revokedMaster = Mockito.mock(JobMaster.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.currentMasterActivation()).thenReturn(UUID.randomUUID());
        when(coordinator.getJobMaster(50L)).thenReturn(null);
        when(coordinator.getJobMaster(60L)).thenReturn(revokedMaster);
        when(revokedMaster.checkTaskGroupOwnership(eq(1), any(), eq(worker))).thenReturn(Map.of());

        // While master switch restoration is in progress, missing job is RETRYABLE, while a
        // resolved job whose slot was reassigned is immediately REVOKED.
        when(coordinator.isJobRestoreInProgress()).thenReturn(true);
        CheckTaskGroupOwnershipOperation duringRestore =
                new CheckTaskGroupOwnershipOperation(List.of(restoringJob, revokedJob));
        duringRestore.setService(server);
        OperationAccessor.setCallerAddress(duringRestore, worker);
        duringRestore.run();
        assertArrayEquals(new byte[] {RETRYABLE, REVOKED}, (byte[]) duringRestore.getResponse());

        // Once restoration finishes, an absent job is definitively REVOKED.
        when(coordinator.isJobRestoreInProgress()).thenReturn(false);
        CheckTaskGroupOwnershipOperation afterRestore =
                new CheckTaskGroupOwnershipOperation(List.of(restoringJob, revokedJob));
        afterRestore.setService(server);
        OperationAccessor.setCallerAddress(afterRestore, worker);
        afterRestore.run();
        assertArrayEquals(new byte[] {REVOKED, REVOKED}, (byte[]) afterRestore.getResponse());
    }

    @Test
    @Timeout(10)
    void batcherIsLinearizableCoalescesWaitersAndDeduplicates() throws Exception {
        OwnershipClaim a = claim(1L, 1, 1L);
        OwnershipClaim b = claim(2L, 1, 1L);
        // The same allocation is now running a different execution. Its verdict must stay
        // independent.
        OwnershipClaim c =
                new OwnershipClaim(
                        b.getLocation(), b.getSequence(), 123L, b.getRun(), b.getMember(), false);

        List<List<OwnershipClaim>> sent = new ArrayList<>();
        List<CompletableFuture<byte[]>> replies = new ArrayList<>();
        JobProcessOwnershipBatcher batcher =
                new JobProcessOwnershipBatcher(
                        groups -> {
                            sent.add(groups);
                            CompletableFuture<byte[]> future = new CompletableFuture<>();
                            replies.add(future);
                            return future;
                        },
                        5000);

        CompletableFuture<Map<OwnershipClaim, Byte>> f1 = batcher.check(Set.of(a));
        CompletableFuture<Map<OwnershipClaim, Byte>> f2 = batcher.check(Set.of(a, b));
        CompletableFuture<Map<OwnershipClaim, Byte>> f3 = batcher.check(Set.of(b, c));

        // Only one RPC in flight; f2 and f3 wait for a fresh second batch.
        assertEquals(1, sent.size());
        assertEquals(List.of(a), sent.get(0));
        assertFalse(f2.isDone());
        assertFalse(f3.isDone());

        replies.get(0).complete(new byte[] {OWNED});
        assertEquals(Map.of(a, OWNED), f1.get(3, TimeUnit.SECONDS));

        // f2 and f3 coalesce into exactly one second RPC with deduplicated union {a, b, c}.
        assertEquals(2, sent.size());
        assertEquals(3, sent.get(1).size());
        assertTrue(sent.get(1).containsAll(List.of(a, b, c)));

        byte[] second = new byte[3];
        for (int i = 0; i < 3; i++) {
            second[i] = sent.get(1).get(i).equals(b) ? REVOKED : OWNED;
        }
        replies.get(1).complete(second);
        assertEquals(Map.of(a, OWNED, b, REVOKED), f2.get(3, TimeUnit.SECONDS));
        assertEquals(Map.of(b, REVOKED, c, OWNED), f3.get(3, TimeUnit.SECONDS));
    }

    @Test
    @Timeout(10)
    void batcherNeverOverlapsPhysicalRpcsWhenCallerTimesOutAndLateSuccessCannotGrantLease()
            throws Exception {
        OwnershipClaim g1 = claim(1L, 1, 1L);
        OwnershipClaim g2 = claim(2L, 1, 1L);
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger inFlightNow = new AtomicInteger();
        AtomicInteger maxConcurrent = new AtomicInteger();
        CompletableFuture<byte[]> stalledTransport = new CompletableFuture<>();

        JobProcessOwnershipBatcher batcher =
                new JobProcessOwnershipBatcher(
                        groups -> {
                            int n = calls.incrementAndGet();
                            int current = inFlightNow.incrementAndGet();
                            maxConcurrent.accumulateAndGet(current, Math::max);
                            if (n == 1) {
                                return stalledTransport.whenComplete(
                                        (ignored, err) -> inFlightNow.decrementAndGet());
                            }
                            byte[] allOwned = new byte[groups.size()];
                            Arrays.fill(allOwned, OWNED);
                            inFlightNow.decrementAndGet();
                            return CompletableFuture.completedFuture(allOwned);
                        },
                        100);

        // Caller 1 starts physical RPC #1 and expires on its own timeout while RPC #1 stays open.
        CompletableFuture<Map<OwnershipClaim, Byte>> caller1 = batcher.check(Set.of(g1));
        ExecutionException timeout1 =
                assertThrows(ExecutionException.class, () -> caller1.get(3, TimeUnit.SECONDS));
        assertTrue(timeout1.getCause() instanceof TimeoutException);
        assertEquals(1, calls.get());
        assertEquals(1, inFlightNow.get());

        // Caller 2 arrives while physical RPC #1 is still unresolved: must NOT launch RPC #2.
        CompletableFuture<Map<OwnershipClaim, Byte>> caller2 = batcher.check(Set.of(g2));
        ExecutionException timeout2 =
                assertThrows(ExecutionException.class, () -> caller2.get(3, TimeUnit.SECONDS));
        assertTrue(timeout2.getCause() instanceof TimeoutException);
        assertEquals(1, calls.get());
        assertEquals(1, maxConcurrent.get());

        // Late success on physical RPC #1 cannot complete already-expired caller1 or caller2, and
        // releases inFlight so a fresh caller3 now executes physical RPC #2.
        stalledTransport.complete(new byte[] {OWNED});
        assertTrue(caller1.isCompletedExceptionally());
        assertTrue(caller2.isCompletedExceptionally());
        assertEquals(1, calls.get());

        assertEquals(Map.of(g1, OWNED), batcher.check(Set.of(g1)).get(3, TimeUnit.SECONDS));
        assertEquals(2, calls.get());
        assertEquals(1, maxConcurrent.get());
    }

    @Test
    void oneFailingJobDoesNotPoisonHealthyJobsInSameBatch() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        OwnershipClaim brokenP1 = claim(10L, 1, 1L);
        OwnershipClaim brokenP2 = claim(10L, 2, 1L);
        OwnershipClaim healthy = claim(20L, 1, 1L);

        CheckTaskGroupOwnershipOperation op =
                new CheckTaskGroupOwnershipOperation(List.of(brokenP1, brokenP2, healthy));
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        JobMaster healthyMaster = Mockito.mock(JobMaster.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.currentMasterActivation()).thenReturn(UUID.randomUUID());
        when(coordinator.isJobRestoreInProgress()).thenReturn(false);
        when(coordinator.getJobMaster(10L))
                .thenThrow(new IllegalStateException("IMap unavailable"));
        when(coordinator.getJobMaster(20L)).thenReturn(healthyMaster);
        when(healthyMaster.checkTaskGroupOwnership(eq(1), any(), eq(worker)))
                .thenReturn(Map.of(healthy, OWNED));

        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.run();

        assertArrayEquals(new byte[] {RETRYABLE, RETRYABLE, OWNED}, (byte[]) op.getResponse());
        verify(coordinator, times(1)).getJobMaster(10L);
        verify(coordinator, times(1)).getJobMaster(20L);
    }

    @Test
    void rejectsMalformedBatchSize() {
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        byte[] validEmpty =
                serializer.toData(new CheckTaskGroupOwnershipOperation(List.of())).toByteArray();
        for (int badSize : new int[] {-1, 100_001}) {
            byte[] tampered = validEmpty.clone();
            int off = tampered.length - 4;
            tampered[off] = (byte) (badSize >>> 24);
            tampered[off + 1] = (byte) (badSize >>> 16);
            tampered[off + 2] = (byte) (badSize >>> 8);
            tampered[off + 3] = (byte) badSize;
            Data data = new HeapData(tampered);
            RuntimeException ex =
                    assertThrows(RuntimeException.class, () -> serializer.toObject(data));
            assertTrue(ex.getCause() instanceof IOException);
        }
    }

    @Test
    @Timeout(10)
    void batcherSkipsCanceledWaitersAndHandlesSynchronousFailureStorm() throws Exception {
        OwnershipClaim g = claim(1L, 1, 1L);
        CompletableFuture<byte[]> first = new CompletableFuture<>();
        AtomicInteger calls = new AtomicInteger();
        JobProcessOwnershipBatcher batcher =
                new JobProcessOwnershipBatcher(
                        groups -> {
                            if (calls.incrementAndGet() == 1) {
                                return first;
                            }
                            return CompletableFuture.completedFuture(new byte[] {OWNED});
                        },
                        5000);

        CompletableFuture<Map<OwnershipClaim, Byte>> active = batcher.check(Set.of(g));
        CompletableFuture<Map<OwnershipClaim, Byte>> canceled = batcher.check(Set.of(g));
        canceled.cancel(false);
        first.complete(new byte[] {OWNED});
        assertEquals(Map.of(g, OWNED), active.get(3, TimeUnit.SECONDS));
        assertEquals(1, calls.get());

        // Trigger a synchronous chain of 5000 already-failed futures via re-entrant check().
        AtomicInteger stormCalls = new AtomicInteger();
        AtomicReference<JobProcessOwnershipBatcher> ref = new AtomicReference<>();
        JobProcessOwnershipBatcher storm =
                new JobProcessOwnershipBatcher(
                        groups -> {
                            int n = stormCalls.incrementAndGet();
                            if (n < 5000) {
                                ref.get().check(Set.of(g));
                                CompletableFuture<byte[]> failed = new CompletableFuture<>();
                                failed.completeExceptionally(
                                        new IllegalStateException("fail-" + n));
                                return failed;
                            }
                            return CompletableFuture.completedFuture(new byte[] {OWNED});
                        },
                        5000);
        ref.set(storm);
        storm.check(Set.of(g));
        assertEquals(5000, stormCalls.get());
        assertEquals(Map.of(g, OWNED), storm.check(Set.of(g)).get(3, TimeUnit.SECONDS));
    }

    @Test
    void retiredMasterCannotIssueAnyDecision() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        var server = Mockito.mock(SeaTunnelServer.class);
        var coordinator = Mockito.mock(CoordinatorService.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.currentMasterActivation()).thenReturn(null);
        var op = new CheckTaskGroupOwnershipOperation(List.of(claim(50L, 1, 1L)));
        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.run();
        assertArrayEquals(new byte[] {RETRYABLE}, (byte[]) op.getResponse());
    }

    @Test
    void changeOfActivationDuringLookupInvalidatesTheWholeBatch() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        var group = claim(70L, 1, 1L);
        var coordinator = Mockito.mock(CoordinatorService.class);
        var master = Mockito.mock(JobMaster.class);
        var server = Mockito.mock(SeaTunnelServer.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.currentMasterActivation())
                .thenReturn(UUID.randomUUID(), UUID.randomUUID());
        when(coordinator.getJobMaster(70L)).thenReturn(master);
        when(master.checkTaskGroupOwnership(eq(1), any(), eq(worker)))
                .thenReturn(Map.of(group, OWNED));
        var op = new CheckTaskGroupOwnershipOperation(List.of(group, claim(71L, 1, 1L)));
        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.run();
        verify(master).checkTaskGroupOwnership(eq(1), any(), eq(worker));
        assertArrayEquals(new byte[] {RETRYABLE, RETRYABLE}, (byte[]) op.getResponse());
    }
}
