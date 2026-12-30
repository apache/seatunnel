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

import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;

/** Tracks live process-slot requests and inherited releases within one activation. */
final class ProcessSlotRequests {
    private final String namespace;
    private final Set<String> pending = new HashSet<>();
    private final Map<String, SlotProfile> grants = new HashMap<>();
    private final Set<String> releasing = new HashSet<>();
    // Only an explicit failed release authorizes this activation to reclaim an inherited grant.
    private final Map<UUID, Set<SlotProfile>> inheritedReleaseRetries = new HashMap<>();

    ProcessSlotRequests(UUID member) {
        namespace = member == null ? null : SlotRequestId.namespace(member);
    }

    String prefix(String id) {
        return namespace == null ? id : namespace + id;
    }

    /** Protects the whole allocation round, including gaps between retry attempts. */
    synchronized void begin(String prefix) {
        if (ownsRequest(prefix)) {
            pending.add(prefix);
        }
    }

    /** Make accepted exact grants visible before dropping protection for in-flight replies. */
    synchronized void finish(String prefix, Collection<SlotProfile> slots) {
        if (!pending.remove(prefix)) {
            return;
        }
        for (SlotProfile slot : slots) {
            String request = SlotRequestId.fromAllocation(slot.getSequence());
            if (request != null && request.startsWith(prefix + ":")) {
                grants.put(slot.getSequence(), slot);
            }
        }
    }

    synchronized void released(long jobId, SlotProfile slot) {
        if (slot.getOwnerJobID() == jobId) {
            grants.remove(slot.getSequence(), slot);
        }
    }

    boolean isInherited(SlotProfile slot) {
        String request = SlotRequestId.fromAllocation(slot.getSequence());
        return namespace != null && request != null && !ownsRequest(request);
    }

    synchronized void inheritedReleaseFailed(
            UUID worker, SlotProfile slot, BooleanSupplier workerStillPresent) {
        if (workerStillPresent.getAsBoolean()) {
            inheritedReleaseRetries.computeIfAbsent(worker, ignored -> new HashSet<>()).add(slot);
        }
    }

    synchronized void inheritedReleaseAcknowledged(UUID worker, SlotProfile slot) {
        Set<SlotProfile> retries = inheritedReleaseRetries.get(worker);
        if (retries != null && retries.remove(slot) && retries.isEmpty()) {
            inheritedReleaseRetries.remove(worker);
        }
    }

    synchronized void workerRemoved(UUID member) {
        grants.keySet().removeIf(sequence -> SlotProfile.issuedBy(sequence, member));
        inheritedReleaseRetries.remove(member);
    }

    /**
     * Reclaims orphaned grants from this activation and retries explicit releases after takeover.
     */
    synchronized List<SlotProfile> claimReleases(WorkerProfile worker, UUID member) {
        List<SlotProfile> releases = new ArrayList<>();
        for (SlotProfile slot : worker.getAssignedSlots()) {
            String sequence = slot.getSequence();
            String request = SlotRequestId.fromAllocation(sequence);
            if (ownsRequest(request)
                    && !pending.contains(request.substring(0, request.lastIndexOf(':')))
                    && !grants.containsKey(sequence)
                    && releasing.add(sequence)) {
                releases.add(slot);
            }
        }
        Set<SlotProfile> retries = inheritedReleaseRetries.get(member);
        if (retries != null) {
            // A timeout can also mean the release succeeded. Replaying the exact token lets the
            // Worker acknowledge an already-released grant without touching its replacement.
            for (SlotProfile retry : retries) {
                if (releasing.add(retry.getSequence())) {
                    releases.add(retry);
                }
            }
        }
        return releases;
    }

    synchronized void releaseFinished(SlotProfile slot) {
        releasing.remove(slot.getSequence());
    }

    private boolean ownsRequest(String request) {
        return namespace != null && request != null && request.startsWith(namespace);
    }
}
