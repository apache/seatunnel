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
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import lombok.extern.slf4j.Slf4j;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Tracks slot requests for workers that accept a caller-supplied allocation sequence. A worker may
 * reserve capacity before replying, even if the master never receives the grant.
 *
 * <p>Register the sequence before dispatch and retain it until failure or release. A heartbeat can
 * then identify an abandoned grant even when it overtakes the reply or the request reaches the
 * worker after a timeout. Only live requests and grants consume space. The namespace excludes
 * direct worker allocations and grants inherited from a previous master.
 */
@Slf4j
final class SlotRequestTracker {
    private final String namespace = UUID.randomUUID() + "/";
    private final AtomicLong next = new AtomicLong();
    private final ConcurrentMap<String, Request> active = new ConcurrentHashMap<>();

    /**
     * Register the request before dispatch so a heartbeat cannot reclaim an in-flight grant.
     * Workers without a tracking identity retain their original request and reply path.
     *
     * @param worker selected worker snapshot
     * @param send sends the request with the supplied sequence, or null for a worker-assigned one
     * @return the worker's reply after validating the grant against the original request
     */
    CompletableFuture<SlotAndWorkerProfile> request(
            WorkerProfile worker, Function<String, CompletableFuture<SlotAndWorkerProfile>> send) {
        String member = worker.slotRequestMemberId();
        if (member == null) {
            return send.apply(null);
        }
        String sequence =
                SlotProfile.allocationSequence(namespace + next.incrementAndGet(), member);
        Request request = new Request(member);
        active.put(sequence, request);
        try {
            return send.apply(sequence)
                    .whenComplete(
                            (reply, failure) -> {
                                SlotProfile grant = reply == null ? null : reply.getSlotProfile();
                                if (failure != null || grant == null) {
                                    active.remove(sequence, request);
                                } else if (active.get(sequence) != request
                                        || !sequence.equals(grant.getSequence())
                                        || !request.member.equals(
                                                reply.getWorkerProfile().slotRequestMemberId())) {
                                    active.remove(sequence, request);
                                    throw new IllegalStateException(
                                            "Unexpected slot assignment from "
                                                    + worker.getAddress());
                                } else {
                                    request.grant = grant;
                                }
                            });
        } catch (RuntimeException | Error failure) {
            active.remove(sequence, request);
            throw failure;
        }
    }

    /**
     * Stop tracking the original grant even if its release reply was lost. A later heartbeat can
     * retry the release only if the worker still owns that exact assignment.
     */
    void onReleaseComplete(long jobId, SlotProfile slot) {
        String sequence = slot.getSequence();
        Request request = sequence == null ? null : active.get(sequence);
        SlotProfile grant = request == null ? null : request.grant;
        if (grant != null && jobId == grant.getOwnerJobID() && grant.equals(slot)) {
            active.remove(sequence, request);
        }
    }

    /** Discard requests for the departed member without affecting a new worker at its address. */
    void onWorkerRemoved(UUID member) {
        if (member != null) {
            String id = member.toString();
            active.values().removeIf(request -> id.equals(request.member));
        }
    }

    /**
     * Uses the normal sequence-checked release path. Claim each orphan while its release is
     * outstanding so overlapping heartbeats cannot start another release. A later snapshot retries
     * only grants still present on the worker.
     */
    void onHeartbeat(WorkerProfile worker, Function<SlotProfile, CompletableFuture<Void>> release) {
        String member = worker.slotRequestMemberId();
        if (member == null || worker.getAssignedSlots() == null) {
            return;
        }
        for (SlotProfile slot : worker.getAssignedSlots()) {
            String sequence = slot.getSequence();
            if (sequence == null
                    || !sequence.startsWith(namespace)
                    || active.containsKey(sequence)) {
                continue;
            }
            Request cleanup = new Request(member);
            if (active.putIfAbsent(sequence, cleanup) != null) {
                continue;
            }
            try {
                release.apply(slot)
                        .whenComplete((ignored, error) -> released(slot, cleanup, error));
            } catch (RuntimeException failure) {
                released(slot, cleanup, failure);
            }
        }
    }

    private void released(SlotProfile slot, Request cleanup, Throwable failure) {
        active.remove(slot.getSequence(), cleanup);
        if (failure != null) {
            log.warn(
                    "Could not reclaim unacknowledged slot {} for job {} on {}",
                    slot.getSlotID(),
                    slot.getOwnerJobID(),
                    slot.getWorker(),
                    failure);
        }
    }

    private static final class Request {
        private final String member;
        private volatile SlotProfile grant;

        private Request(String member) {
            this.member = member;
        }
    }
}
