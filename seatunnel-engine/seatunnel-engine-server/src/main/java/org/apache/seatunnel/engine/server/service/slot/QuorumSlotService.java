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

package org.apache.seatunnel.engine.server.service.slot;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.cluster.Address;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Slot service of a worker that runs without Hazelcast.
 *
 * <p>The slot arithmetic is the same as {@link DefaultSlotService}: fixed or dynamic slots, newest
 * identity per assignment, and the same release checks. What disappears is the heartbeat to the
 * master and the member attributes, because on the quorum plane worker liveness is the membership
 * lease and the coordinator learns about the worker from its registration.
 */
@Experimental
public class QuorumSlotService implements SlotService {

    private static final Logger LOGGER = LoggerFactory.getLogger(QuorumSlotService.class);

    private final Address workerAddress;
    private final TaskExecutionService taskExecutionService;
    private final SlotServiceConfig config;
    private final IdGenerator idGenerator = new IdGenerator();

    private volatile boolean initStatus;
    private volatile Map<String, String> attributes = Collections.emptyMap();
    private volatile boolean slotless;
    private String slotServiceSequence;
    private Map<Integer, SlotContext> contexts;
    private Map<Integer, SlotProfile> assignedSlots;
    private Map<Integer, SlotProfile> unassignedSlots;
    private final AtomicReference<ResourceProfile> assignedResource =
            new AtomicReference<>(new ResourceProfile());
    private final AtomicReference<ResourceProfile> unassignedResource =
            new AtomicReference<>(new ResourceProfile());

    public QuorumSlotService(
            Address workerAddress,
            TaskExecutionService taskExecutionService,
            SlotServiceConfig config) {
        this.workerAddress = workerAddress;
        this.taskExecutionService = taskExecutionService;
        this.config = config;
    }

    @Override
    public synchronized void init() {
        initStatus = true;
        slotServiceSequence = UUID.randomUUID().toString();
        contexts = new ConcurrentHashMap<>();
        assignedSlots = new ConcurrentHashMap<>();
        unassignedSlots = new ConcurrentHashMap<>();
        assignedResource.set(new ResourceProfile());
        if (!slotless && !config.isDynamicSlot()) {
            initFixedSlots();
        }
        unassignedResource.set(slotless ? new ResourceProfile() : getNodeResource());
    }

    /**
     * Declares the attributes this worker advertises during registration.
     *
     * <p>Dedicated mode uses them to mark a worker as an agent (no slots) or as a child owned by
     * one job. The map is copied, so later edits by the caller cannot change a registered profile.
     *
     * @param attributes registration attributes, or null to advertise none
     */
    public void setAttributes(Map<String, String> attributes) {
        this.attributes =
                attributes == null || attributes.isEmpty()
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new HashMap<>(attributes));
    }

    /**
     * Stops this worker from offering slots.
     *
     * <p>A resident worker in dedicated mode is an agent: it only launches child workers, so it
     * must never be selected by a slot request even if a filter regresses. Must be called before
     * {@link #init()}.
     */
    public void markSlotless() {
        this.slotless = true;
    }

    @Override
    public void reset() {
        if (!initStatus) {
            synchronized (this) {
                if (!initStatus) {
                    close();
                    init();
                }
            }
        }
    }

    @Override
    public synchronized SlotAndWorkerProfile requestSlot(
            long jobId, ResourceProfile resourceProfile) {
        SlotProfile profile = selectBestMatchSlot(resourceProfile);
        if (profile != null) {
            profile.assign(jobId, UUID.randomUUID().toString());
            assignedResource.accumulateAndGet(profile.getResourceProfile(), ResourceProfile::merge);
            unassignedResource.accumulateAndGet(
                    profile.getResourceProfile(), ResourceProfile::subtract);
            unassignedSlots.remove(profile.getSlotID());
            assignedSlots.put(profile.getSlotID(), profile);
            contexts.computeIfAbsent(
                    profile.getSlotID(), id -> new SlotContext(id, taskExecutionService));
        }
        LOGGER.debug(
                "received slot request, jobID: {}, resource profile: {}, return: {}",
                jobId,
                resourceProfile,
                profile);
        return new SlotAndWorkerProfile(getWorkerProfile(), profile);
    }

    @Override
    public SlotContext getSlotContext(SlotProfile slotProfile) {
        SlotContext context = contexts.get(slotProfile.getSlotID());
        if (context == null) {
            throw new WrongTargetSlotException(
                    "Unknown slot in slot service, slot profile: " + slotProfile);
        }
        return context;
    }

    @Override
    public synchronized void releaseSlot(long jobId, SlotProfile profile) {
        SlotProfile assignedSlot = assignedSlots.get(profile.getSlotID());
        if (assignedSlot == null) {
            throw new WrongTargetSlotException(
                    "Not exist this slot in slot service, slot profile: " + profile);
        }
        if (!assignedSlot.getSequence().equals(profile.getSequence())) {
            throw new WrongTargetSlotException(
                    "Wrong slot sequence in profile, slot profile: " + profile);
        }
        if (assignedSlot.getOwnerJobID() != jobId) {
            throw new WrongTargetSlotException(
                    String.format("The profile %s not belong with job %d", assignedSlot, jobId));
        }

        assignedResource.accumulateAndGet(
                assignedSlot.getResourceProfile(), ResourceProfile::subtract);
        unassignedResource.accumulateAndGet(
                assignedSlot.getResourceProfile(), ResourceProfile::merge);
        assignedSlot.unassigned();
        if (!config.isDynamicSlot()) {
            unassignedSlots.put(assignedSlot.getSlotID(), assignedSlot);
        }
        assignedSlots.remove(assignedSlot.getSlotID());
        contexts.remove(assignedSlot.getSlotID());
    }

    @Override
    public void close() {
        initStatus = false;
    }

    @Override
    public synchronized WorkerProfile getWorkerProfile() {
        WorkerProfile workerProfile = new WorkerProfile(workerAddress);
        workerProfile.setProfile(getNodeResource());
        workerProfile.setAssignedSlots(assignedSlots.values().toArray(new SlotProfile[0]));
        workerProfile.setUnassignedSlots(unassignedSlots.values().toArray(new SlotProfile[0]));
        workerProfile.setUnassignedResource(unassignedResource.get());
        workerProfile.setDynamicSlot(config.isDynamicSlot() && !slotless);
        workerProfile.setAttributes(new HashMap<>(attributes));
        return workerProfile;
    }

    private SlotProfile selectBestMatchSlot(ResourceProfile profile) {
        if (slotless) {
            return null;
        }
        if (unassignedSlots.isEmpty() && !config.isDynamicSlot()) {
            return null;
        }
        if (config.isDynamicSlot()) {
            if (unassignedResource.get().enoughThan(profile)) {
                return new SlotProfile(
                        workerAddress, (int) idGenerator.getNextId(), profile, slotServiceSequence);
            }
            return null;
        }
        Optional<SlotProfile> result =
                unassignedSlots.values().stream()
                        .filter(slot -> slot.getResourceProfile().enoughThan(profile))
                        .min(
                                (first, second) ->
                                        Long.compare(
                                                first.getResourceProfile()
                                                        .getHeapMemory()
                                                        .getBytes(),
                                                second.getResourceProfile()
                                                        .getHeapMemory()
                                                        .getBytes()));
        return result.orElse(null);
    }

    private void initFixedSlots() {
        long maxMemory = Runtime.getRuntime().maxMemory();
        for (int i = 0; i < config.getSlotNum(); i++) {
            unassignedSlots.put(
                    i,
                    new SlotProfile(
                            workerAddress,
                            i,
                            new ResourceProfile(
                                    CPU.of(0),
                                    Memory.of(maxMemory / Math.max(1, config.getSlotNum()))),
                            slotServiceSequence));
        }
    }

    private ResourceProfile getNodeResource() {
        return new ResourceProfile(CPU.of(0), Memory.of(Runtime.getRuntime().maxMemory()));
    }
}
