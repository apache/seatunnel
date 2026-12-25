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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Linearizable single-flight coalescer for worker-to-master ownership checks. At most one batch RPC
 * is in flight per worker. Callers arriving while a batch is running wait for the next fresh batch
 * so no caller ever receives a response started before it asked.
 */
final class JobProcessOwnershipBatcher {
    private static final class Waiter {
        private final Set<TaskGroupLocation> requested;
        private final CompletableFuture<Set<TaskGroupLocation>> future = new CompletableFuture<>();

        Waiter(Collection<TaskGroupLocation> requested) {
            this.requested = new HashSet<>(requested);
        }
    }

    private final Function<List<TaskGroupLocation>, CompletableFuture<boolean[]>> sender;
    private final long batchTimeoutMs;
    private final List<Waiter> waiting = new ArrayList<>();
    private boolean inFlight;

    JobProcessOwnershipBatcher(
            Function<List<TaskGroupLocation>, CompletableFuture<boolean[]>> sender,
            long batchTimeoutMs) {
        this.sender = sender;
        this.batchTimeoutMs = batchTimeoutMs;
    }

    CompletableFuture<Set<TaskGroupLocation>> check(Collection<TaskGroupLocation> groups) {
        if (groups.isEmpty()) {
            return CompletableFuture.completedFuture(Set.of());
        }
        Waiter waiter = new Waiter(groups);
        List<Waiter> batch = null;
        synchronized (this) {
            waiting.add(waiter);
            if (!inFlight) {
                inFlight = true;
                batch = drainWaitingLocked();
            }
        }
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
            Map<TaskGroupLocation, Integer> indexByGroup = new LinkedHashMap<>();
            for (Waiter waiter : batch) {
                for (TaskGroupLocation group : waiter.requested) {
                    indexByGroup.putIfAbsent(group, indexByGroup.size());
                }
            }
            List<TaskGroupLocation> union = new ArrayList<>(indexByGroup.keySet());
            CompletableFuture<boolean[]> rpc;
            try {
                rpc = sender.apply(union);
                if (batchTimeoutMs > 0 && !rpc.isDone()) {
                    rpc.orTimeout(batchTimeoutMs, TimeUnit.MILLISECONDS);
                }
            } catch (Throwable error) {
                batch = finish(batch, indexByGroup, null, error);
                continue;
            }
            if (rpc.isDone()) {
                // Handle already-completed or failed futures iteratively to avoid deep recursion.
                boolean[] result = null;
                Throwable error = null;
                try {
                    result = rpc.join();
                } catch (Throwable t) {
                    error = t;
                }
                batch = finish(batch, indexByGroup, result, error);
                continue;
            }
            final List<Waiter> pendingBatch = batch;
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

    private List<Waiter> finish(
            List<Waiter> batch,
            Map<TaskGroupLocation, Integer> indexByGroup,
            boolean[] owned,
            Throwable error) {
        List<Waiter> next = null;
        synchronized (this) {
            if (waiting.isEmpty()) {
                inFlight = false;
            } else {
                next = drainWaitingLocked();
            }
        }
        if (error == null && (owned == null || owned.length != indexByGroup.size())) {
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
                Set<TaskGroupLocation> result = new HashSet<>();
                for (TaskGroupLocation group : waiter.requested) {
                    Integer idx = indexByGroup.get(group);
                    if (idx != null && owned[idx]) {
                        result.add(group);
                    }
                }
                waiter.future.complete(result);
            }
        }
        return next;
    }
}
