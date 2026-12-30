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
import java.util.function.LongPredicate;

/** Tracks live process-slot requests within one resource manager activation. */
final class ProcessSlotRequests {
    private final String namespace;
    private final Set<String> pending = new HashSet<>();
    private final Map<String, SlotProfile> grants = new HashMap<>();
    private final Set<String> releasing = new HashSet<>();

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

    synchronized void workerRemoved(UUID member) {
        grants.keySet().removeIf(sequence -> SlotProfile.issuedBy(sequence, member));
    }

    /**
     * A different activation can have persisted a confirmed slot before losing the Master role. Its
     * absence here only authorizes a check against pipeline ownership on the Worker.
     */
    Set<String> previousGrants(WorkerProfile worker, UUID member, LongPredicate recovered) {
        Set<String> candidates = new HashSet<>();
        if (namespace != null) {
            for (SlotProfile slot : worker.getAssignedSlots()) {
                String request = unclaimedRequest(worker, member, slot);
                if (request != null
                        && !ownsRequest(request)
                        && recovered.test(slot.getOwnerJobID())) {
                    candidates.add(slot.getSequence());
                }
            }
        }
        return candidates;
    }

    private static String unclaimedRequest(WorkerProfile worker, UUID member, SlotProfile slot) {
        if (slot == null
                || !worker.isUnclaimed(slot.getSlotID())
                || !worker.getAddress().equals(slot.getWorker())
                || !SlotProfile.issuedBy(slot.getSequence(), member)) {
            return null;
        }
        return SlotRequestId.fromAllocation(slot.getSequence());
    }

    /** Only this activation may use absence of a tracked request as proof of abandonment. */
    synchronized List<SlotProfile> claimOrphans(WorkerProfile worker, UUID member) {
        List<SlotProfile> orphans = new ArrayList<>();
        for (SlotProfile slot : worker.getAssignedSlots()) {
            String request = unclaimedRequest(worker, member, slot);
            if (ownsRequest(request)
                    && !pending.contains(request.substring(0, request.lastIndexOf(':')))
                    && !grants.containsKey(slot.getSequence())
                    && releasing.add(slot.getSequence())) {
                orphans.add(slot);
            }
        }
        return orphans;
    }

    synchronized void releaseFinished(SlotProfile slot) {
        releasing.remove(slot.getSequence());
    }

    private boolean ownsRequest(String request) {
        return namespace != null && request != null && request.startsWith(namespace);
    }
}
