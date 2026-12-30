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

package org.apache.seatunnel.engine.server.process.lease;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Linearizable single-flight coalescer for worker-to-master ownership checks.
 *
 * <p>Contracts:
 *
 * <ul>
 *   <li>At most one physical master RPC is in flight per child and master generation. {@link
 *       #inFlight} stays {@code true} until the underlying transport {@link CompletionStage}
 *       actually completes; per-caller timeouts never release {@link #inFlight} or spawn an
 *       overlapping RPC.
 *   <li>Callers arriving while a batch is in flight queue in {@link #waiting} for the next fresh
 *       batch so no caller ever receives ownership data fetched before it asked.
 *   <li>Each caller's future expires independently after {@link #batchTimeoutMs} milliseconds, so a
 *       stalled transport fails callers closed without extending leases and a late transport
 *       success can never complete an already-timed-out or canceled caller.
 * </ul>
 */
public final class JobProcessOwnershipBatcher {
    private static final class Waiter {
        private final Set<OwnershipClaim> requested;
        private final CompletableFuture<Map<OwnershipClaim, Byte>> future =
                new CompletableFuture<>();

        Waiter(Collection<OwnershipClaim> requested) {
            this.requested = new HashSet<>(requested);
        }
    }

    private final Function<List<OwnershipClaim>, CompletionStage<byte[]>> sender;
    /** Independent per-caller timeout in milliseconds (0 disables the per-caller timeout). */
    private final long batchTimeoutMs;
    /** Guarded by {@code this}: callers queued for the next physical RPC after the current one. */
    private final List<Waiter> waiting = new ArrayList<>();
    /**
     * Guarded by {@code this}: true while a physical transport RPC (or its synchronous handoff) is
     * outstanding. Released only in {@link #finish} or when an empty batch drains {@link #waiting}.
     */
    private boolean inFlight;

    public JobProcessOwnershipBatcher(
            Function<List<OwnershipClaim>, CompletionStage<byte[]>> sender, long batchTimeoutMs) {
        this.sender = sender;
        this.batchTimeoutMs = batchTimeoutMs;
    }

    /**
     * Enqueues a fresh ownership check for {@code groups}. Returns a future mapping each requested
     * group to its 3-state ownership code ({@code OWNED}, {@code REVOKED}, or {@code RETRYABLE}).
     */
    public CompletableFuture<Map<OwnershipClaim, Byte>> check(Collection<OwnershipClaim> groups) {
        if (groups.isEmpty()) {
            return CompletableFuture.completedFuture(Map.of());
        }
        Waiter waiter = new Waiter(groups);
        if (batchTimeoutMs > 0) {
            waiter.future.orTimeout(batchTimeoutMs, TimeUnit.MILLISECONDS);
        }
        List<Waiter> batch = null;
        synchronized (this) {
            waiting.add(waiter);
            if (!inFlight) {
                inFlight = true;
                batch = drainWaitingLocked();
            }
        }
        // A stalled transport owns its physical request until it completes. It must
        // not retain expired callers in the next batch for the lifetime of the Worker.
        waiter.future.whenComplete(
                (ignored, error) -> {
                    if (error != null) {
                        synchronized (this) {
                            waiting.remove(waiter);
                        }
                    }
                });
        if (batch != null) {
            dispatch(batch);
        }
        return waiter.future;
    }

    private List<Waiter> drainWaitingLocked() {
        List<Waiter> batch = new ArrayList<>(waiting);
        waiting.clear();
        return batch;
    }

    private static List<Waiter> dropDone(List<Waiter> batch) {
        List<Waiter> active = new ArrayList<>(batch.size());
        for (Waiter waiter : batch) {
            if (!waiter.future.isDone()) {
                active.add(waiter);
            }
        }
        return active;
    }

    private void dispatch(List<Waiter> initial) {
        List<Waiter> batch = initial;
        while (batch != null) {
            batch = dropDone(batch);
            if (batch.isEmpty()) {
                synchronized (this) {
                    if (waiting.isEmpty()) {
                        inFlight = false;
                        return;
                    }
                    batch = drainWaitingLocked();
                }
                continue;
            }
            // Never coalesce distinct allocations at the same task location.
            Map<OwnershipClaim, Integer> indexByGroup = new LinkedHashMap<>();
            for (Waiter waiter : batch) {
                for (OwnershipClaim group : waiter.requested) {
                    indexByGroup.putIfAbsent(group, indexByGroup.size());
                }
            }
            List<OwnershipClaim> union = new ArrayList<>(indexByGroup.keySet());
            CompletionStage<byte[]> rpc;
            try {
                rpc = sender.apply(union);
            } catch (Throwable error) {
                batch = finish(batch, indexByGroup, null, error);
                continue;
            }
            if (rpc == null) {
                batch =
                        finish(
                                batch,
                                indexByGroup,
                                null,
                                new IllegalStateException("Null ownership batch future"));
                continue;
            }
            // Handle already-completed transport futures iteratively to avoid deep recursion.
            if (rpc.toCompletableFuture().isDone()) {
                byte[] result = null;
                Throwable error = null;
                try {
                    result = rpc.toCompletableFuture().join();
                } catch (Throwable t) {
                    error = t;
                }
                batch = finish(batch, indexByGroup, result, error);
                continue;
            }
            final List<Waiter> pendingBatch = batch;
            // inFlight remains true until the actual underlying transport CompletionStage finishes.
            rpc.whenComplete(
                    (result, error) -> {
                        List<Waiter> next = finish(pendingBatch, indexByGroup, result, error);
                        if (next != null) {
                            dispatch(next);
                        }
                    });
            return;
        }
    }

    /**
     * Completes only still-active waiters from {@code batch} after the physical transport finishes,
     * and either releases {@link #inFlight} or hands off the next queued batch. Already-expired or
     * canceled waiters are skipped so a late transport reply can never grant a lease.
     */
    private List<Waiter> finish(
            List<Waiter> batch,
            Map<OwnershipClaim, Integer> indexByGroup,
            byte[] statuses,
            Throwable error) {
        List<Waiter> next = null;
        synchronized (this) {
            if (waiting.isEmpty()) {
                inFlight = false;
            } else {
                next = drainWaitingLocked();
            }
        }
        if (error == null && (statuses == null || statuses.length != indexByGroup.size())) {
            error = new IllegalStateException("Mismatched ownership batch response");
        }
        if (error != null) {
            for (Waiter waiter : batch) {
                waiter.future.completeExceptionally(error);
            }
        } else {
            for (Waiter waiter : batch) {
                if (waiter.future.isDone()) {
                    continue;
                }
                Map<OwnershipClaim, Byte> result = new HashMap<>(waiter.requested.size());
                for (OwnershipClaim group : waiter.requested) {
                    Integer idx = indexByGroup.get(group);
                    if (idx != null) {
                        result.put(group, statuses[idx]);
                    }
                }
                waiter.future.complete(result);
            }
        }
        return next;
    }
}
