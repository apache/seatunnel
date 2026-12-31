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

package org.apache.seatunnel.resource.process.lease;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus.OWNED;
import static org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus.REVOKED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobProcessOwnershipBatcherTest {

    private static OwnershipClaim claim(long job, int pipeline, long group) {
        return new OwnershipClaim(
                new TaskGroupLocation(job, pipeline, group), "grant-" + group, group, false);
    }

    @Test
    void sameGrantKeepsExecutionAndCallbackDecisionsSeparate() {
        OwnershipClaim active = claim(1, 1, 1);
        OwnershipClaim next =
                new OwnershipClaim(active.getLocation(), active.getSequence(), 2, false);
        JobProcessOwnershipBatcher batcher =
                new JobProcessOwnershipBatcher(
                        claims -> {
                            byte[] result = new byte[claims.size()];
                            result[claims.indexOf(next)] = OWNED;
                            return CompletableFuture.completedFuture(result);
                        },
                        0);
        assertEquals(
                Map.of(active, REVOKED, next, OWNED, next.forCallback(), REVOKED),
                batcher.check(List.of(active, next, next.forCallback())).join());
    }

    @Test
    void oneWorkerTickCombinesRenewalsButDeploymentDoesNotWaitForTheTick() throws Exception {
        OwnershipClaim first = claim(1L, 1, 1L);
        OwnershipClaim second = claim(2L, 1, 1L);
        List<List<OwnershipClaim>> requests = new ArrayList<>();
        JobProcessOwnershipBatcher batcher =
                new JobProcessOwnershipBatcher(
                        claims -> {
                            requests.add(claims);
                            byte[] statuses = new byte[claims.size()];
                            Arrays.fill(statuses, OWNED);
                            return CompletableFuture.completedFuture(statuses);
                        },
                        5000);
        CompletableFuture<Map<OwnershipClaim, Byte>> a = batcher.enqueue(Set.of(first));
        // Cancellation before the tick removes just this waiter, even with another live request.
        assertTrue(batcher.enqueue(Set.of(claim(3L, 1, 1L))).cancel(false));
        CompletableFuture<Map<OwnershipClaim, Byte>> b = batcher.enqueue(Set.of(second));
        assertTrue(requests.isEmpty());
        batcher.flush();
        assertEquals(List.of(List.of(first, second)), requests);
        assertEquals(Map.of(first, OWNED), a.get(1, TimeUnit.SECONDS));
        assertEquals(Map.of(second, OWNED), b.get(1, TimeUnit.SECONDS));
        batcher.flush();
        assertEquals(1, requests.size());
        assertEquals(Map.of(first, OWNED), batcher.check(Set.of(first)).get(1, TimeUnit.SECONDS));
        assertEquals(2, requests.size());
    }

    @Test
    @Timeout(10)
    void batcherIsLinearizableCoalescesWaitersAndDeduplicates() throws Exception {
        OwnershipClaim a = claim(1L, 1, 1L);
        OwnershipClaim b = claim(2L, 1, 1L);
        // The same location is now owned by a different allocation. Its verdict must stay
        // independent.
        OwnershipClaim c =
                new OwnershipClaim(b.getLocation(), "replacement", b.getExecutionId(), false);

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
}
