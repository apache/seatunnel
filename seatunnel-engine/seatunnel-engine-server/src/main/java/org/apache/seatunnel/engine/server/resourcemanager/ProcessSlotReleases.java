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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotReleaseUpdate;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Persists exact release intents before sending them and replays them on Worker heartbeats. */
@Slf4j
final class ProcessSlotReleases {

    private final IMap<UUID, List<SlotProfile>> pending;
    private final Set<UUID> reading = ConcurrentHashMap.newKeySet();
    private final ConcurrentMap<String, CompletableFuture<Void>> inFlight =
            new ConcurrentHashMap<>();

    ProcessSlotReleases(HazelcastInstance cluster) {
        pending = cluster.getMap("engine_pendingSlotReleases");
    }

    CompletableFuture<Void> release(
            UUID worker, SlotProfile slot, boolean recorded, Supplier<CompletionStage<Void>> send) {
        String sequence = slot.getSequence();
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> previous = inFlight.putIfAbsent(sequence, result);
        if (previous != null) {
            return new CompletableFuture<>(previous);
        }

        try {
            CompletionStage<Void> ready =
                    recorded
                            ? CompletableFuture.completedFuture(null)
                            : pending.submitToKey(worker, new SlotReleaseUpdate(slot, true));
            ready.thenCompose(unused -> send.get())
                    .thenCompose(
                            unused ->
                                    pending.submitToKey(worker, new SlotReleaseUpdate(slot, false)))
                    .whenComplete((unused, error) -> finish(sequence, result, error));
        } catch (RuntimeException error) {
            finish(sequence, result, error);
        }
        return new CompletableFuture<>(result);
    }

    private void finish(String sequence, CompletableFuture<Void> result, Throwable error) {
        inFlight.remove(sequence, result);
        if (error == null) {
            result.complete(null);
        } else {
            result.completeExceptionally(error);
        }
    }

    void recover(UUID worker, Consumer<SlotProfile> retry) {
        if (!reading.add(worker)) {
            return;
        }
        try {
            pending.getAsync(worker)
                    .whenComplete(
                            (slots, error) -> {
                                try {
                                    if (error != null) {
                                        log.warn(
                                                "Could not read pending slot releases for {}",
                                                worker,
                                                error);
                                    } else if (slots != null) {
                                        slots.forEach(retry);
                                    }
                                } finally {
                                    reading.remove(worker);
                                }
                            });
        } catch (RuntimeException error) {
            reading.remove(worker);
            log.warn("Could not read pending slot releases for {}", worker, error);
        }
    }

    void discardWorker(UUID worker) {
        try {
            pending.removeAsync(worker)
                    .exceptionally(
                            error -> {
                                log.warn(
                                        "Could not discard pending slot releases for {}",
                                        worker,
                                        error);
                                return null;
                            });
        } catch (RuntimeException error) {
            log.warn("Could not discard pending slot releases for {}", worker, error);
        }
    }

    void discardDeparted(Predicate<UUID> isMember) {
        try {
            pending.keySet().stream()
                    .filter(worker -> !isMember.test(worker))
                    .forEach(this::discardWorker);
        } catch (RuntimeException error) {
            log.warn("Could not discard pending slot releases for departed workers", error);
        }
    }
}
