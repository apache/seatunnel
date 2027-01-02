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
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.WorkerJobTable;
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
    private ScheduledExecutorService scheduledExecutorService;
    private final SlotServiceConfig config;
    private volatile boolean initStatus;
    private final IdGenerator idGenerator;
    private final TaskExecutionService taskExecutionService;
    private final WorkerJobTable jobTable;
    private ConcurrentMap<Integer, SlotContext> contexts;
    private String slotServiceSequence;

    private volatile CentralProcessor processor;
    private volatile long[] previousCpuTicks;

    public DefaultSlotService(
            NodeEngineImpl nodeEngine,
            TaskExecutionService taskExecutionService,
            SlotServiceConfig config) {
        this(nodeEngine, taskExecutionService, config, taskExecutionService.getJobTable());
    }

    /** Uses the same worker job table for slot reservations and task deployments. */
    public DefaultSlotService(
            NodeEngineImpl nodeEngine,
            TaskExecutionService taskExecutionService,
            SlotServiceConfig config,
            WorkerJobTable jobTable) {
        this.nodeEngine = nodeEngine;
        this.config = config;
        this.taskExecutionService = taskExecutionService;
        this.jobTable = Objects.requireNonNull(jobTable, "jobTable");
        this.idGenerator = new IdGenerator();
    }

    @Override
    public synchronized void init() {
        if (scheduledExecutorService != null) {
            return;
        }
        initStatus = true;
        slotServiceSequence = UUID.randomUUID().toString();
        contexts = new ConcurrentHashMap<>();
        assignedSlots = new ConcurrentHashMap<>();
        unassignedSlots = new ConcurrentHashMap<>();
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

    /** Drops previous allocations on re-registration without reopening a stopped service. */
    @Override
    public synchronized void reset() {
        if (!initStatus && scheduledExecutorService != null) {
            close();
            init();
        }
    }

    /** A successful allocation holds one job reference, even before its first deployment. */
    @Override
    public synchronized SlotAndWorkerProfile requestSlot(
            long jobId, ResourceProfile resourceProfile) {
        if (scheduledExecutorService == null) {
            throw new IllegalStateException("Slot service is not running");
        }
        initStatus = false;
        SlotProfile profile = selectBestMatchSlot(resourceProfile);
        if (profile == null) {
            return new SlotAndWorkerProfile(getWorkerProfile(), null);
        }
        ResourceProfile assigned = assignedResource.get();
        ResourceProfile available = unassignedResource.get();
        int slotId = profile.getSlotID();
        String sequence = UUID.randomUUID().toString();
        SlotContext context =
                new SlotContext(
                        slotId, taskExecutionService, sequence, jobTable.acquireSlot(jobId));
        try {
            profile.assign(jobId, sequence);
            assignedResource.set(assigned.merge(profile.getResourceProfile()));
            unassignedResource.set(available.subtract(profile.getResourceProfile()));
            unassignedSlots.remove(slotId);
            assignedSlots.put(slotId, profile);
            contexts.put(slotId, context);
            LOGGER.fine(
                    String.format(
                            "received slot request, jobID: %d, resource profile: %s, return: %s",
                            jobId, resourceProfile, profile));
            return new SlotAndWorkerProfile(getWorkerProfile(), profile);
        } catch (RuntimeException | Error failure) {
            assignedResource.set(assigned);
            unassignedResource.set(available);
            retireAllocation(context, profile);
            throw failure;
        }
    }

    /** Matches the complete allocation, including same-job reuse of a fixed slot. */
    @Override
    public synchronized SlotContext getSlotContext(SlotProfile slotProfile) {
        SlotContext context = contexts.get(slotProfile.getSlotID());
        if (context == null
                || !context.getSequence().equals(slotProfile.getSequence())
                || context.getJobSlot().jobId() != slotProfile.getOwnerJobID()
                || !nodeEngine.getThisAddress().equals(slotProfile.getWorker())) {
            throw new WrongTargetSlotException(
                    "No matching allocation for slot profile: " + slotProfile);
        }
        return context;
    }

    /** Invalidates the deployment context before making the resources available again. */
    @Override
    public synchronized void releaseSlot(long jobId, SlotProfile profile) {
        LOGGER.info(
                String.format(
                        "received slot release request, jobID: %d, slot: %s", jobId, profile));
        SlotContext context = getSlotContext(profile);
        if (profile.getOwnerJobID() != jobId) {
            throw new WrongTargetSlotException(
                    String.format("Slot %s does not belong to job %d", profile, jobId));
        }
        SlotProfile assignedSlot = assignedSlots.get(profile.getSlotID());
        retireAllocation(context, assignedSlot);
        assignedResource.accumulateAndGet(
                assignedSlot.getResourceProfile(), ResourceProfile::subtract);
        unassignedResource.accumulateAndGet(
                assignedSlot.getResourceProfile(), ResourceProfile::merge);
    }

    /** Roll back a failed request or return a slot, including after job admission has stopped. */
    private void retireAllocation(SlotContext context, SlotProfile assignedSlot) {
        context.release();
        contexts.remove(assignedSlot.getSlotID());
        assignedSlots.remove(assignedSlot.getSlotID());
        assignedSlot.unassigned();
        if (!config.isDynamicSlot()) {
            // A delayed local request may still hold the old profile. Its allocation identity must
            // stay unchanged even when this exact slot is immediately reassigned to the same job.
            unassignedSlots.put(
                    assignedSlot.getSlotID(),
                    new SlotProfile(
                            assignedSlot.getWorker(),
                            assignedSlot.getSlotID(),
                            assignedSlot.getResourceProfile(),
                            slotServiceSequence));
        }
    }

    /** Retires every outstanding slot. Running deployments own independent job references. */
    @Override
    public synchronized void close() {
        if (scheduledExecutorService != null) {
            scheduledExecutorService.shutdownNow();
            scheduledExecutorService = null;
            contexts.values().forEach(SlotContext::release);
            contexts.clear();
            assignedSlots.clear();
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
