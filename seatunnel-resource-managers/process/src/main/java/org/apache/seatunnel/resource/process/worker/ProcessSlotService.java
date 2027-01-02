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

package org.apache.seatunnel.resource.process.worker;

import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.resource.process.ProcessResourceManager;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.HashMap;
import java.util.Map;

/**
 * Couples slot assignments on one parent worker to per-job process reservations. Several slots can
 * share the same executor. Only deployment starts a JVM. The inherited heartbeat calls {@link
 * #getWorkerProfile()} under the same monitor as reservation and rollback.
 */
final class ProcessSlotService extends DefaultSlotService {
    private final ProcessResourceManager resources;
    // Only process grants are replayable. The slot service monitor protects both indexes.
    private final Map<String, SlotProfile> grants = new HashMap<>();
    private boolean started;

    ProcessSlotService(
            NodeEngineImpl node,
            TaskExecutionService tasks,
            SlotServiceConfig config,
            ProcessResourceManager resources) {
        super(node, tasks, config);
        this.resources = resources;
    }

    @Override
    public synchronized void init() {
        grants.clear();
        super.init();
        started = true;
    }

    /**
     * Hold the heartbeat monitor until both resources are assigned. A retried request returns its
     * original grant without charging the job twice. Roll back a refused reservation before any
     * caller can observe a partial grant.
     *
     * @param jobId requesting job
     * @param requested resources needed by one task group
     * @param sequence unique identity shared by the request and its slot
     * @param requestedHeapMb requested job heap or zero for this worker's default
     * @return the slot backed by a process reservation, or null if either resource is unavailable
     */
    @Override
    protected SlotProfile allocateSlot(
            long jobId, ResourceProfile requested, String sequence, int requestedHeapMb) {
        SlotProfile existing = grants.get(sequence);
        if (existing != null) {
            if (existing.getOwnerJobID() != jobId) {
                throw new IllegalStateException("Slot request already belongs to another job");
            }
            if (!resources.matchesHeap(jobId, requestedHeapMb)) {
                throw new IllegalStateException("Slot request changed the job heap");
            }
            return existing;
        }
        SlotProfile slot = super.allocateSlot(jobId, requested, sequence, requestedHeapMb);
        if (slot == null) {
            return null;
        }
        boolean reserved = false;
        try {
            reserved = resources.reserveSlot(jobId, slot.getSequence(), requestedHeapMb);
            if (!reserved) {
                return null;
            }
            grants.put(sequence, slot);
            return slot;
        } finally {
            if (!reserved) {
                super.releaseSlot(jobId, slot);
            }
        }
    }

    /** Use the admission sample, including its absence when stale, on load-reporting heartbeats. */
    @Override
    protected WorkerProfile getWorkerProfileWithSystemLoad() {
        return getWorkerProfile();
    }

    /** Publishes slot counts and process admission from the same assignment boundary. */
    @Override
    public synchronized WorkerProfile getWorkerProfile() {
        WorkerProfile profile = super.getWorkerProfile();
        resources.describe(profile);
        return profile;
    }

    /** Release process capacity only after validation, outside the slot service monitor. */
    @Override
    public void releaseSlot(long jobId, SlotProfile slot) {
        synchronized (this) {
            super.releaseSlot(jobId, slot);
            grants.remove(slot.getSequence());
        }
        resources.releaseSlot(jobId, slot.getSequence());
    }

    /** A reset discards the old assignment map, including reservations without a deployment. */
    @Override
    public synchronized void close() {
        super.close();
        if (!started) {
            return;
        }
        started = false;
        for (SlotProfile slot : grants.values()) {
            resources.releaseSlot(slot.getOwnerJobID(), slot.getSequence());
        }
        grants.clear();
    }
}
