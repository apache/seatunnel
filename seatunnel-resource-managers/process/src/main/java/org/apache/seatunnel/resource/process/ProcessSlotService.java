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

package org.apache.seatunnel.resource.process;

import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import com.hazelcast.spi.impl.NodeEngineImpl;

/**
 * Couples slot assignments on one parent worker to per-job process reservations. Several slots can
 * share the same executor. Only deployment starts a JVM. The inherited heartbeat calls {@link
 * #getWorkerProfile()} under the same monitor as reservation and rollback.
 */
final class ProcessSlotService extends DefaultSlotService {
    private final ProcessResourceManager resources;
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
        super.init();
        started = true;
    }

    /**
     * Hold the same monitor used by the heartbeat snapshot until both resources are assigned. The
     * slot service generates the assignment token. If process admission fails, return the slot
     * before any caller can observe a partial grant.
     *
     * @param jobId requesting job
     * @param requested resources needed by one task group
     * @return a snapshot reflecting both the slot and the process decision
     */
    @Override
    public synchronized SlotAndWorkerProfile requestSlot(long jobId, ResourceProfile requested) {
        SlotAndWorkerProfile result = super.requestSlot(jobId, requested);
        SlotProfile slot = result.getSlotProfile();
        if (slot == null) {
            return result;
        }
        boolean reserved = false;
        try {
            reserved = resources.reserveSlot(jobId, slot.getSequence());
        } finally {
            if (!reserved) {
                super.releaseSlot(jobId, slot);
            }
        }
        if (!reserved) {
            return new SlotAndWorkerProfile(getWorkerProfile(), null);
        }
        resources.describe(result.getWorkerProfile());
        return result;
    }

    /** Publishes slot counts and process admission from the same assignment boundary. */
    @Override
    public synchronized WorkerProfile getWorkerProfile() {
        WorkerProfile profile = super.getWorkerProfile();
        resources.describe(profile);
        return profile;
    }

    /**
     * Capture the token before the fixed slot is cleared. Only a successful, validated release may
     * return capacity. Waiting for process termination must not block unrelated slot grants.
     */
    @Override
    public void releaseSlot(long jobId, SlotProfile slot) {
        String sequence;
        synchronized (this) {
            sequence = slot.getSequence();
            super.releaseSlot(jobId, slot);
        }
        resources.releaseSlot(jobId, sequence);
    }

    /** A reset discards the old assignment map, including reservations without a deployment. */
    @Override
    public synchronized void close() {
        super.close();
        if (!started) {
            return;
        }
        started = false;
        for (SlotProfile slot : super.getWorkerProfile().getAssignedSlots()) {
            resources.releaseSlot(slot.getOwnerJobID(), slot.getSequence());
        }
    }
}
