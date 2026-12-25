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
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation;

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
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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

    @Test
    void batchesPerPipelineAndSerializesCompactly() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        Address worker = new Address("127.0.0.1", 5801);
        TaskGroupLocation g1 = new TaskGroupLocation(10L, 1, 1L);
        TaskGroupLocation g2 = new TaskGroupLocation(10L, 1, 2L);
        TaskGroupLocation g3 = new TaskGroupLocation(10L, 2, 1L);
        TaskGroupLocation missingJob = new TaskGroupLocation(99L, 1, 1L);

        CheckTaskGroupOwnershipOperation original =
                new CheckTaskGroupOwnershipOperation(List.of(g1, g2, g3, missingJob));
        Data data = serializer.toData(original);
        CheckTaskGroupOwnershipOperation op = serializer.toObject(data);

        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        JobMaster jobMaster = Mockito.mock(JobMaster.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.getJobMaster(10L)).thenReturn(jobMaster);
        when(coordinator.getJobMaster(99L)).thenReturn(null);
        when(jobMaster.filterOwnedTaskGroups(eq(1), any(), eq(worker))).thenReturn(Set.of(g1));
        when(jobMaster.filterOwnedTaskGroups(eq(2), any(), eq(worker))).thenReturn(Set.of(g3));

        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.run();

        assertArrayEquals(new boolean[] {true, false, true, false}, (boolean[]) op.getResponse());
        // Exactly one lookup per pipeline even though pipeline 1 had two groups.
        verify(jobMaster, times(1)).filterOwnedTaskGroups(eq(1), any(), eq(worker));
        verify(jobMaster, times(1)).filterOwnedTaskGroups(eq(2), any(), eq(worker));
        verify(coordinator, times(1)).getJobMaster(10L);
        verify(coordinator, times(1)).getJobMaster(99L);
    }

    @Test
    @Timeout(10)
    void batcherIsLinearizableCoalescesWaitersAndDeduplicates() throws Exception {
        TaskGroupLocation a = new TaskGroupLocation(1L, 1, 1L);
        TaskGroupLocation b = new TaskGroupLocation(2L, 1, 1L);
        TaskGroupLocation c = new TaskGroupLocation(3L, 1, 1L);

        List<List<TaskGroupLocation>> sent = new ArrayList<>();
        List<CompletableFuture<boolean[]>> replies = new ArrayList<>();
        JobProcessOwnershipBatcher batcher =
                new JobProcessOwnershipBatcher(
                        groups -> {
                            sent.add(groups);
                            CompletableFuture<boolean[]> future = new CompletableFuture<>();
                            replies.add(future);
                            return future;
                        },
                        5000);

        CompletableFuture<Set<TaskGroupLocation>> f1 = batcher.check(Set.of(a));
        CompletableFuture<Set<TaskGroupLocation>> f2 = batcher.check(Set.of(a, b));
        CompletableFuture<Set<TaskGroupLocation>> f3 = batcher.check(Set.of(b, c));

        // Only one RPC in flight; f2 and f3 wait for a fresh second batch.
        assertEquals(1, sent.size());
        assertEquals(List.of(a), sent.get(0));
        assertFalse(f2.isDone());
        assertFalse(f3.isDone());

        replies.get(0).complete(new boolean[] {true});
        assertEquals(Set.of(a), f1.get(3, TimeUnit.SECONDS));

        // f2 and f3 coalesce into exactly one second RPC with deduplicated union {a, b, c}.
        assertEquals(2, sent.size());
        assertEquals(3, sent.get(1).size());
        assertTrue(sent.get(1).containsAll(List.of(a, b, c)));

        boolean[] second = new boolean[3];
        for (int i = 0; i < 3; i++) {
            second[i] = !sent.get(1).get(i).equals(b); // revoke b only
        }
        replies.get(1).complete(second);
        assertEquals(Set.of(a), f2.get(3, TimeUnit.SECONDS));
        assertEquals(Set.of(c), f3.get(3, TimeUnit.SECONDS));
    }

    @Test
    @Timeout(10)
    void batcherRecoversAfterFailureAndTimeout() throws Exception {
        TaskGroupLocation g = new TaskGroupLocation(1L, 1, 1L);
        AtomicInteger calls = new AtomicInteger();
        JobProcessOwnershipBatcher batcher =
                new JobProcessOwnershipBatcher(
                        groups -> {
                            int n = calls.incrementAndGet();
                            if (n == 1) {
                                return new CompletableFuture<>(); // hangs until timeout
                            }
                            if (n == 2) {
                                CompletableFuture<boolean[]> failed = new CompletableFuture<>();
                                failed.completeExceptionally(new IllegalStateException("boom"));
                                return failed;
                            }
                            return CompletableFuture.completedFuture(new boolean[] {true});
                        },
                        100);

        CompletableFuture<Set<TaskGroupLocation>> timedOut = batcher.check(Set.of(g));
        CompletableFuture<Set<TaskGroupLocation>> failedAfter = batcher.check(Set.of(g));
        assertThrows(ExecutionException.class, () -> timedOut.get(3, TimeUnit.SECONDS));
        assertThrows(ExecutionException.class, () -> failedAfter.get(3, TimeUnit.SECONDS));
        assertEquals(Set.of(g), batcher.check(Set.of(g)).get(3, TimeUnit.SECONDS));
        assertEquals(3, calls.get());
    }

    @Test
    void oneFailingJobDoesNotPoisonHealthyJobsInSameBatch() throws Exception {
        Address worker = new Address("127.0.0.1", 5801);
        TaskGroupLocation brokenP1 = new TaskGroupLocation(10L, 1, 1L);
        TaskGroupLocation brokenP2 = new TaskGroupLocation(10L, 2, 1L);
        TaskGroupLocation healthy = new TaskGroupLocation(20L, 1, 1L);

        CheckTaskGroupOwnershipOperation op =
                new CheckTaskGroupOwnershipOperation(List.of(brokenP1, brokenP2, healthy));
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinator = Mockito.mock(CoordinatorService.class);
        JobMaster healthyMaster = Mockito.mock(JobMaster.class);
        when(server.getCoordinatorService()).thenReturn(coordinator);
        when(coordinator.getJobMaster(10L))
                .thenThrow(new IllegalStateException("IMap unavailable"));
        when(coordinator.getJobMaster(20L)).thenReturn(healthyMaster);
        when(healthyMaster.filterOwnedTaskGroups(eq(1), any(), eq(worker)))
                .thenReturn(Set.of(healthy));

        op.setService(server);
        OperationAccessor.setCallerAddress(op, worker);
        op.run();

        assertArrayEquals(new boolean[] {false, false, true}, (boolean[]) op.getResponse());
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
        TaskGroupLocation g = new TaskGroupLocation(1L, 1, 1L);
        CompletableFuture<boolean[]> first = new CompletableFuture<>();
        AtomicInteger calls = new AtomicInteger();
        JobProcessOwnershipBatcher batcher =
                new JobProcessOwnershipBatcher(
                        groups -> {
                            if (calls.incrementAndGet() == 1) {
                                return first;
                            }
                            return CompletableFuture.completedFuture(new boolean[] {true});
                        },
                        5000);

        CompletableFuture<Set<TaskGroupLocation>> active = batcher.check(Set.of(g));
        CompletableFuture<Set<TaskGroupLocation>> canceled = batcher.check(Set.of(g));
        canceled.cancel(false);
        first.complete(new boolean[] {true});
        assertEquals(Set.of(g), active.get(3, TimeUnit.SECONDS));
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
                                CompletableFuture<boolean[]> failed = new CompletableFuture<>();
                                failed.completeExceptionally(
                                        new IllegalStateException("fail-" + n));
                                return failed;
                            }
                            return CompletableFuture.completedFuture(new boolean[] {true});
                        },
                        5000);
        ref.set(storm);
        storm.check(Set.of(g));
        assertEquals(5000, stormCalls.get());
        assertEquals(Set.of(g), storm.check(Set.of(g)).get(3, TimeUnit.SECONDS));
    }
}
