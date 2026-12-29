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
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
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
 *   <li>At most one physical master RPC is in flight per worker at any time. {@link #inFlight}
 *       stays {@code true} until the underlying transport {@link CompletionStage} actually
 *       completes; per-caller timeouts never release {@link #inFlight} or spawn an overlapping RPC.
 *   <li>Callers arriving while a batch is in flight queue in {@link #waiting} for the next fresh
 *       batch so no caller ever receives ownership data fetched before it asked.
 *   <li>Each caller's future expires independently after {@link #batchTimeoutMs} milliseconds, so a
 *       stalled transport fails callers closed without extending leases and a late transport
 *       success can never complete an already-timed-out or canceled caller.
 * </ul>
 */
public final class JobProcessOwnershipBatcher {

    private final Function<List<OwnershipClaim>, CompletionStage<byte[]>> sender;
    /** Independent per-caller timeout in milliseconds (0 disables the per-caller timeout). */
    private final long batchTimeoutMs;
    /** Guarded by {@code this}: callers queued for the next physical RPC after the current one. */
    private final Set<OwnershipRequest> waiting = new LinkedHashSet<>();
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

    /** Deployment must establish ownership before the first task can run. */
    public CompletableFuture<Map<OwnershipClaim, Byte>> check(Collection<OwnershipClaim> groups) {
        CompletableFuture<Map<OwnershipClaim, Byte>> result = enqueue(groups);
        flush();
        return result;
    }

    /** Queue a renewal for the next worker batch. The deadline includes time in the queue. */
    CompletableFuture<Map<OwnershipClaim, Byte>> enqueue(Collection<OwnershipClaim> groups) {
        if (groups.isEmpty()) {
            return CompletableFuture.completedFuture(Map.of());
        }
        OwnershipRequest waiter = new OwnershipRequest(groups);
        if (batchTimeoutMs > 0) {
            waiter.future.orTimeout(batchTimeoutMs, TimeUnit.MILLISECONDS);
        }
        synchronized (this) {
            waiting.add(waiter);
        }
        // A stalled RPC must not retain expired callers in the next batch.
        waiter.future.whenComplete(
                (ignored, error) -> {
                    if (error != null) {
                        removeWaiting(waiter);
                    }
                });
        return waiter.future;
    }

    private synchronized void removeWaiting(OwnershipRequest waiter) {
        waiting.remove(waiter);
    }

    /**
     * Drains all waiting jobs together. A request already in flight owns its own completion and
     * will drain any later arrivals, so no caller can consume a stale confirmation.
     */
    void flush() {
        List<OwnershipRequest> batch;
        synchronized (this) {
            if (inFlight || waiting.isEmpty()) {
                return;
            }
            inFlight = true;
            batch = drainWaitingLocked();
        }
        dispatch(batch);
    }

    private List<OwnershipRequest> drainWaitingLocked() {
        List<OwnershipRequest> batch = new ArrayList<>(waiting);
        waiting.clear();
        return batch;
    }

    private static List<OwnershipRequest> dropDone(List<OwnershipRequest> batch) {
        List<OwnershipRequest> active = new ArrayList<>(batch.size());
        for (OwnershipRequest waiter : batch) {
            if (!waiter.future.isDone()) {
                active.add(waiter);
            }
        }
        return active;
    }

    private void dispatch(List<OwnershipRequest> initial) {
        List<OwnershipRequest> batch = initial;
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
            for (OwnershipRequest waiter : batch) {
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
            final List<OwnershipRequest> pendingBatch = batch;
            // inFlight remains true until the actual underlying transport CompletionStage finishes.
            rpc.whenComplete(
                    (result, error) -> {
                        List<OwnershipRequest> next =
                                finish(pendingBatch, indexByGroup, result, error);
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
    private List<OwnershipRequest> finish(
            List<OwnershipRequest> batch,
            Map<OwnershipClaim, Integer> indexByGroup,
            byte[] statuses,
            Throwable error) {
        List<OwnershipRequest> next = null;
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
            for (OwnershipRequest waiter : batch) {
                waiter.future.completeExceptionally(error);
            }
        } else {
            for (OwnershipRequest waiter : batch) {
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
