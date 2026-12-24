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

import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import oshi.SystemInfo;
import oshi.hardware.CentralProcessor;
import oshi.hardware.HardwareAbstractionLayer;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** The slot service of seatunnel server, used for manage slot in worker. */
public class DefaultSlotService implements SlotService {

    private static final ILogger LOGGER = Logger.getLogger(DefaultSlotService.class);
    private static final long DEFAULT_HEARTBEAT_TIMEOUT = 5000;
    private static final int SYSTEM_LOAD_SEND_INTERVAL = 2;
    private final NodeEngineImpl nodeEngine;

    private AtomicReference<ResourceProfile> unassignedResource;

    private AtomicReference<ResourceProfile> assignedResource;

    private ConcurrentMap<Integer, SlotProfile> assignedSlots;

    private ConcurrentMap<Integer, SlotProfile> unassignedSlots;
    private ConcurrentMap<Integer, ReleasingSlot> releasingSlots;
    private ScheduledExecutorService scheduledExecutorService;
    private final SlotServiceConfig config;
    private volatile boolean initStatus;
    private final IdGenerator idGenerator;
    private final TaskExecutionService taskExecutionService;
    private ConcurrentMap<Integer, SlotContext> contexts;
    private String slotServiceSequence;

    private volatile CentralProcessor processor;
    private volatile long[] previousCpuTicks;

    public DefaultSlotService(
            NodeEngineImpl nodeEngine,
            TaskExecutionService taskExecutionService,
            SlotServiceConfig config) {
        this.nodeEngine = nodeEngine;
        this.config = config;
        this.taskExecutionService = taskExecutionService;
        this.idGenerator = new IdGenerator();
    }

    @Override
    public void init() {
        initStatus = true;
        slotServiceSequence = UUID.randomUUID().toString();
        contexts = new ConcurrentHashMap<>();
        assignedSlots = new ConcurrentHashMap<>();
        unassignedSlots = new ConcurrentHashMap<>();
        releasingSlots = new ConcurrentHashMap<>();
        unassignedResource = new AtomicReference<>(new ResourceProfile());
        assignedResource = new AtomicReference<>(new ResourceProfile());
        scheduledExecutorService =
                Executors.newSingleThreadScheduledExecutor(
                        r ->
                                new Thread(
                                        r,
                                        String.format(
                                                "hz.%s.seaTunnel.slotService.thread",
                                                nodeEngine.getHazelcastInstance().getName())));
        if (!config.isDynamicSlot()) {
            initFixedSlots();
        }
        unassignedResource.set(getNodeResource());
        AtomicInteger systemLoadSendCountDown = new AtomicInteger(SYSTEM_LOAD_SEND_INTERVAL);
        scheduledExecutorService.scheduleAtFixedRate(
                () -> {
                    try {
                        LOGGER.fine(
                                "start send heartbeat to resource manager, this address: "
                                        + nodeEngine.getClusterService().getThisAddress());
                        // Must first obtain SYSTEM_LOAD and then obtain workProfile. If you obtain
                        // workProfile first and then obtain SYSTEM_LOAD, resource information will
                        // be reported inaccurately.
                        SystemLoadInfo systemLoadInfo =
                                Optional.of(systemLoadSendCountDown.decrementAndGet())
                                        .filter(
                                                count ->
                                                        count == 0
                                                                && config.getAllocateStrategy()
                                                                        == AllocateStrategy
                                                                                .SYSTEM_LOAD)
                                        .map(
                                                count -> {
                                                    systemLoadSendCountDown.set(
                                                            SYSTEM_LOAD_SEND_INTERVAL);
                                                    SystemLoadInfo info = new SystemLoadInfo();
                                                    info.setCpuPercentage(getCpuPercentage());
                                                    info.setMemPercentage(getMemPercentage());
                                                    LOGGER.fine("send system load info to master");
                                                    return info;
                                                })
                                        .orElse(null);

                        WorkerProfile workerProfile = getWorkerProfile();
                        Optional.ofNullable(systemLoadInfo)
                                .ifPresent(workerProfile::setSystemLoadInfo);

                        sendToMaster(new WorkerHeartbeatOperation(workerProfile)).join();
                    } catch (Exception e) {
                        LOGGER.warning(
                                "failed send heartbeat to resource manager, will retry later. this address: "
                                        + nodeEngine.getClusterService().getThisAddress());
                    }
                },
                0,
                DEFAULT_HEARTBEAT_TIMEOUT,
                TimeUnit.MILLISECONDS);
    }

    @Override
    public void reset() {
        if (!initStatus) {
            synchronized (this) {
                if (!initStatus) {
                    this.close();
                    init();
                }
            }
        }
    }

    @Override
    public synchronized SlotAndWorkerProfile requestSlot(
            long jobId, ResourceProfile resourceProfile) {
        initStatus = false;
        SlotProfile profile = selectBestMatchSlot(resourceProfile);
        if (profile != null) {
            // A fixed slot can return to the same job after release, so every assignment needs a
            // new identity instead of reusing the worker-service sequence.
            profile.assign(jobId, UUID.randomUUID().toString());
            assignedResource.accumulateAndGet(profile.getResourceProfile(), ResourceProfile::merge);
            unassignedResource.accumulateAndGet(
                    profile.getResourceProfile(), ResourceProfile::subtract);
            unassignedSlots.remove(profile.getSlotID());
            assignedSlots.put(profile.getSlotID(), profile);
            // Create a fresh SlotContext per allocation so releasing an older allocation can never
            // affect or accept a delayed deployment for a reassigned slot ID.
            contexts.put(
                    profile.getSlotID(),
                    new SlotContext(
                            profile.getSlotID(),
                            jobId,
                            profile.getSequence(),
                            taskExecutionService));
        }
        LOGGER.fine(
                String.format(
                        "received slot request, jobID: %d, resource profile: %s, return: %s",
                        jobId, resourceProfile, profile));
        return new SlotAndWorkerProfile(
                getWorkerProfile(), profile == null ? null : copySlotProfile(profile));
    }

    @Override
    public SlotContext getSlotContext(SlotProfile slotProfile) {
        if (slotProfile == null) {
            throw new WrongTargetSlotException("Slot profile must not be null");
        }
        synchronized (this) {
            SlotProfile assignedSlot =
                    requireAssignedSlot(slotProfile.getOwnerJobID(), slotProfile);
            SlotContext context = contexts.get(assignedSlot.getSlotID());
            if (context == null
                    || context.isReleased()
                    || !context.matchesAllocation(
                            assignedSlot.getOwnerJobID(),
                            assignedSlot.getSlotID(),
                            assignedSlot.getSequence())) {
                throw new WrongTargetSlotException(
                        "Unknown or stale slot context in slot service, slot profile: "
                                + slotProfile);
            }
            return context;
        }
    }

    @Override
    public void releaseSlot(long jobId, SlotProfile profile) {
        final ReleasingSlot releasingSlot;
        synchronized (this) {
            LOGGER.info(
                    String.format(
                            "received slot release request, jobID: %d, slot: %s", jobId, profile));
            SlotProfile assignedSlot = requireAssignedSlot(jobId, profile);
            int releasedSlotId = assignedSlot.getSlotID();
            String releasedSequence = assignedSlot.getSequence();
            assignedSlots.remove(releasedSlotId);
            SlotContext releasedContext = contexts.remove(releasedSlotId);
            if (releasedContext != null) {
                // Fence in-flight deployments before releasing the slot-service monitor so no late
                // publication for this allocation can become active. markReleased() only flips a
                // boolean under the SlotContext leaf lock; cancellation and cleanup tracking run
                // outside the slot-service monitor.
                releasedContext.markReleased();
            }
            // Keep capacity accounted as occupied until matching task groups finish terminating
            // and cleaning up. Neither assignedResource nor unassignedResource/unassignedSlots
            // moves until completeSlotRelease runs once for this exact allocation.
            releasingSlot =
                    new ReleasingSlot(
                            jobId,
                            releasedSlotId,
                            releasedSequence,
                            assignedSlot,
                            releasingSlots);
            releasingSlots.put(releasedSlotId, releasingSlot);
        }
        // Cancel only task groups bound to this exact allocation outside the slot-service monitor
        // so lock ordering with TaskExecutionService cannot invert.
        if (taskExecutionService == null) {
            completeSlotRelease(releasingSlot);
            return;
        }
        CompletableFuture<Void> cleanupFuture;
        try {
            cleanupFuture =
                    taskExecutionService.cancelTaskGroupsForSlotAsync(
                            jobId, releasingSlot.slotId, releasingSlot.sequence);
        } catch (Throwable t) {
            handleSlotReleaseFailure(releasingSlot, t);
            return;
        }
        if (cleanupFuture == null) {
            completeSlotRelease(releasingSlot);
            return;
        }
        cleanupFuture.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        handleSlotReleaseFailure(releasingSlot, failure);
                    } else {
                        completeSlotRelease(releasingSlot);
                    }
                });
    }

    private void completeSlotRelease(ReleasingSlot releasing) {
        if (!releasing.tryFinalize()) {
            return;
        }
        synchronized (this) {
            // Guard against reset(), duplicate callbacks, and delayed callbacks from an earlier
            // allocation that previously used the same slot ID.
            if (this.releasingSlots != releasing.ownerReleasingSlots
                    || !this.releasingSlots.remove(releasing.slotId, releasing)) {
                return;
            }
            SlotProfile assignedSlot = releasing.slotProfile;
            assignedResource.accumulateAndGet(
                    assignedSlot.getResourceProfile(), ResourceProfile::subtract);
            unassignedResource.accumulateAndGet(
                    assignedSlot.getResourceProfile(), ResourceProfile::merge);
            assignedSlot.unassigned();
            if (!config.isDynamicSlot()) {
                unassignedSlots.put(assignedSlot.getSlotID(), assignedSlot);
            }
            LOGGER.info(
                    String.format(
                            "completed slot release after task cleanup, jobID: %d, slotId: %d,"
                                    + " sequence: %s",
                            releasing.jobId, releasing.slotId, releasing.sequence));
        }
    }

    private void handleSlotReleaseFailure(ReleasingSlot releasing, Throwable failure) {
        if (!releasing.tryFinalize()) {
            return;
        }
        LOGGER.severe(
                String.format(
                        "slot release cleanup failed; keeping capacity unavailable for reuse,"
                                + " jobID: %d, slotId: %d, sequence: %s",
                        releasing.jobId, releasing.slotId, releasing.sequence),
                failure);
    }

    private static final class ReleasingSlot {
        private final long jobId;
        private final int slotId;
        private final String sequence;
        private final SlotProfile slotProfile;
        private final ConcurrentMap<Integer, ReleasingSlot> ownerReleasingSlots;
        private final AtomicBoolean finalized = new AtomicBoolean(false);

        private ReleasingSlot(
                long jobId,
                int slotId,
                String sequence,
                SlotProfile slotProfile,
                ConcurrentMap<Integer, ReleasingSlot> ownerReleasingSlots) {
            this.jobId = jobId;
            this.slotId = slotId;
            this.sequence = sequence;
            this.slotProfile = slotProfile;
            this.ownerReleasingSlots = ownerReleasingSlots;
        }

        private boolean tryFinalize() {
            return finalized.compareAndSet(false, true);
        }
    }

    private SlotProfile requireAssignedSlot(long expectedJobId, SlotProfile profile) {
        if (profile == null) {
            throw new WrongTargetSlotException("Slot profile must not be null");
        }
        SlotProfile assignedSlot = assignedSlots.get(profile.getSlotID());
        if (assignedSlot == null) {
            throw new WrongTargetSlotException(
                    "Not exist this slot in slot service, slot profile: " + profile);
        }
        if (profile.getSequence() == null
                || !Objects.equals(assignedSlot.getSequence(), profile.getSequence())) {
            throw new WrongTargetSlotException(
                    "Wrong slot sequence in profile, slot profile: " + profile);
        }
        if (assignedSlot.getOwnerJobID() != expectedJobId) {
            throw new WrongTargetSlotException(
                    String.format(
                            "The profile %s not belong with job %d", assignedSlot, expectedJobId));
        }
        return assignedSlot;
    }

    private static SlotProfile copySlotProfile(SlotProfile source) {
        SlotProfile copy =
                new SlotProfile(
                        source.getWorker(),
                        source.getSlotID(),
                        source.getResourceProfile(),
                        source.getSequence());
        copy.assign(source.getOwnerJobID(), source.getSequence());
        return copy;
    }

    @Override
    public void close() {
        if (scheduledExecutorService != null) {
            scheduledExecutorService.shutdownNow();
        }
    }

    /**
     * Select the best match slot for the profile.
     *
     * @return the best match slot, null if no suitable slot found.
     */
    private SlotProfile selectBestMatchSlot(ResourceProfile profile) {
        if (unassignedSlots.isEmpty() && !config.isDynamicSlot()) {
            return null;
        }
        if (config.isDynamicSlot()) {
            if (unassignedResource.get().enoughThan(profile)) {
                return new SlotProfile(
                        nodeEngine.getThisAddress(),
                        (int) idGenerator.getNextId(),
                        profile,
                        slotServiceSequence);
            }
        } else {
            Optional<SlotProfile> result =
                    unassignedSlots.values().stream()
                            .filter(slot -> slot.getResourceProfile().enoughThan(profile))
                            .min(
                                    (slot1, slot2) -> {
                                        if (slot1.getResourceProfile().getHeapMemory().getBytes()
                                                != slot2.getResourceProfile()
                                                        .getHeapMemory()
                                                        .getBytes()) {
                                            return slot1.getResourceProfile()
                                                                            .getHeapMemory()
                                                                            .getBytes()
                                                                    - slot2.getResourceProfile()
                                                                            .getHeapMemory()
                                                                            .getBytes()
                                                            >= 0
                                                    ? 1
                                                    : -1;
                                        } else {
                                            return slot1.getResourceProfile().getCpu().getCore()
                                                    - slot2.getResourceProfile().getCpu().getCore();
                                        }
                                    });
            return result.orElse(null);
        }
        return null;
    }

    private void initFixedSlots() {
        long maxMemory = Runtime.getRuntime().maxMemory();
        for (int i = 0; i < config.getSlotNum(); i++) {
            unassignedSlots.put(
                    i,
                    new SlotProfile(
                            nodeEngine.getThisAddress(),
                            i,
                            new ResourceProfile(
                                    CPU.of(0),
                                    Memory.of(maxMemory / Math.max(1, config.getSlotNum()))),
                            slotServiceSequence));
        }
    }

    @Override
    public synchronized WorkerProfile getWorkerProfile() {
        WorkerProfile workerProfile = new WorkerProfile(nodeEngine.getThisAddress());
        workerProfile.setProfile(getNodeResource());
        workerProfile.setAssignedSlots(assignedSlots.values().toArray(new SlotProfile[0]));
        workerProfile.setUnassignedSlots(unassignedSlots.values().toArray(new SlotProfile[0]));
        workerProfile.setUnassignedResource(unassignedResource.get());
        workerProfile.setAttributes(nodeEngine.getLocalMember().getAttributes());
        workerProfile.setDynamicSlot(config.isDynamicSlot());
        return workerProfile;
    }

    private ResourceProfile getNodeResource() {
        return new ResourceProfile(CPU.of(0), Memory.of(Runtime.getRuntime().maxMemory()));
    }

    public <E> InvocationFuture<E> sendToMaster(Operation operation) {
        return NodeEngineUtil.sendOperationToMasterNode(nodeEngine, operation);
    }

    public double getMemPercentage() {
        MemoryMXBean memoryMxBean = ManagementFactory.getMemoryMXBean();
        MemoryUsage heapMemoryUsage = memoryMxBean.getHeapMemoryUsage();
        return ((double) heapMemoryUsage.getUsed() / (double) heapMemoryUsage.getMax());
    }

    public double getCpuPercentage() {
        try {
            CentralProcessor p = getProcessor();
            long[] prev = previousCpuTicks;
            if (prev == null) {
                previousCpuTicks = p.getSystemCpuLoadTicks();
                return 0D;
            }
            double load = p.getSystemCpuLoadBetweenTicks(prev);
            previousCpuTicks = p.getSystemCpuLoadTicks();
            if (Double.isNaN(load) || Double.isInfinite(load)) {
                return 0D;
            }
            return Math.max(0D, Math.min(1D, load));
        } catch (Throwable ignored) {
            return 0D;
        }
    }

    private CentralProcessor getProcessor() {
        CentralProcessor local = processor;
        if (local != null) {
            return local;
        }
        synchronized (this) {
            if (processor == null) {
                SystemInfo si = new SystemInfo();
                HardwareAbstractionLayer hal = si.getHardware();
                processor = hal.getProcessor();
            }
            return processor;
        }
    }
}
