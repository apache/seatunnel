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

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.SlotAdmission;
import org.apache.seatunnel.engine.server.execution.SlotAllocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Member;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import oshi.SystemInfo;
import oshi.hardware.CentralProcessor;
import oshi.hardware.HardwareAbstractionLayer;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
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
    // Deduplicate retries only while the original assignment is live. Reallocation always
    // receives a fresh sequence so a delayed release cannot free the new slot.
    private final Map<String, SlotProfile> processRequests = new HashMap<>();
    // A reply lost before the coordinator records ownership has no normal release callback.
    private final Map<String, UnclaimedSlot> unclaimed = new HashMap<>();

    private static final class UnclaimedSlot {
        final UUID issuer;
        long since = System.nanoTime();
        boolean confirmed;
        UUID checkRequestedBy;
        UUID ownershipVerifiedBy;

        UnclaimedSlot(UUID issuer) {
            this.issuer = issuer;
        }
    }

    private static final long RECONCILE_AFTER = TimeUnit.MINUTES.toNanos(10);
    private Map<String, SlotContext> contexts;
    private String slotServiceSequence;
    private long snapshotSequence;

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

    // Resolve admission from the same execution service that consumes the allocation.
    private SlotAdmission admission() {
        return taskExecutionService == null ? null : taskExecutionService.getSlotAdmission();
    }

    @Override
    public void init() {
        SlotAdmission admission = admission();
        initStatus = true;
        slotServiceSequence = UUID.randomUUID().toString();
        contexts = new HashMap<>();
        assignedSlots = new ConcurrentHashMap<>();
        unassignedSlots = new ConcurrentHashMap<>();
        unassignedResource = new AtomicReference<>(new ResourceProfile());
        assignedResource = new AtomicReference<>(new ResourceProfile());
        scheduledExecutorService =
                Executors.newScheduledThreadPool(
                        admission == null ? 1 : 3,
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
        if (admission != null) {
            // Neither host probes nor a partitioned ownership map may stall worker heartbeats.
            // Use separate non-overlapping tasks, both stopped by close() before a reset.
            scheduledExecutorService.scheduleWithFixedDelay(
                    () -> {
                        try {
                            admission.sampleLoad();
                        } catch (RuntimeException failure) {
                            LOGGER.warning("Failed to sample worker process load", failure);
                        }
                    },
                    0,
                    DEFAULT_HEARTBEAT_TIMEOUT,
                    TimeUnit.MILLISECONDS);
            scheduledExecutorService.scheduleWithFixedDelay(
                    () -> {
                        try {
                            reconcileUnclaimed();
                        } catch (RuntimeException failure) {
                            LOGGER.warning("Failed to reconcile unclaimed process slots", failure);
                        }
                    },
                    DEFAULT_HEARTBEAT_TIMEOUT,
                    DEFAULT_HEARTBEAT_TIMEOUT,
                    TimeUnit.MILLISECONDS);
        }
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
                                                    LOGGER.fine("send system load info to master");
                                                    return getSystemLoadInfo();
                                                })
                                        .orElse(null);

                        WorkerProfile workerProfile = getWorkerProfile();
                        Optional.ofNullable(systemLoadInfo)
                                .ifPresent(workerProfile::setSystemLoadInfo);

                        UUID master = admission == null ? null : currentMaster();
                        Set<String> previous =
                                this.<Set<String>>sendToMaster(
                                                new WorkerHeartbeatOperation(workerProfile))
                                        .join();
                        if (previous != null && master != null && master.equals(currentMaster())) {
                            requestOwnershipChecks(master, previous);
                        }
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

    private UUID currentMaster() {
        var address = nodeEngine.getMasterAddress();
        Member master = address == null ? null : nodeEngine.getClusterService().getMember(address);
        return master == null ? null : master.getUuid();
    }

    private synchronized void requestOwnershipChecks(UUID master, Set<String> previous) {
        for (String sequence : previous) {
            UnclaimedSlot pending = unclaimed.get(sequence);
            if (pending != null) {
                pending.checkRequestedBy = master;
            }
        }
    }

    /**
     * Only a recovered Master can identify grants from an earlier activation. Check them promptly.
     * The grace period merely limits rechecks of known owners. A deployment or a confirmation
     * during the distributed read invalidates the candidate.
     */
    private void reconcileUnclaimed() {
        UUID master = currentMaster();
        long now = System.nanoTime();
        Map<String, Long> candidates = new HashMap<>();
        Set<Long> jobs = new HashSet<>();
        synchronized (this) {
            if (unclaimed.isEmpty()) {
                return;
            }
            for (SlotProfile slot : new ArrayList<>(assignedSlots.values())) {
                UnclaimedSlot pending = unclaimed.get(slot.getSequence());
                if (pending == null) {
                    continue;
                }
                // Only confirmed grants can have been published by a departed issuer.
                if (!pending.confirmed
                        && pending.issuer != null
                        && nodeEngine.getClusterService().getMember(pending.issuer) == null) {
                    releaseSlot(slot.getOwnerJobID(), slot);
                } else if (master != null
                        && master.equals(pending.checkRequestedBy)
                        && (!master.equals(pending.ownershipVerifiedBy)
                                || now - pending.since >= RECONCILE_AFTER)) {
                    pending.checkRequestedBy = null;
                    candidates.put(slot.getSequence(), pending.since);
                    jobs.add(slot.getOwnerJobID());
                }
            }
        }
        if (candidates.isEmpty()) {
            return;
        }
        Set<String> owned = new HashSet<>();
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> allocations =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        for (PipelineLocation key : allocations.keySet()) {
            if (!jobs.contains(key.getJobId())) {
                continue;
            }
            Map<TaskGroupLocation, SlotProfile> pipeline = allocations.get(key);
            if (pipeline == null) {
                continue;
            }
            for (SlotProfile slot : pipeline.values()) {
                if (slot != null && candidates.containsKey(slot.getSequence())) {
                    owned.add(slot.getSequence());
                }
            }
        }
        synchronized (this) {
            if (!master.equals(currentMaster())) {
                return;
            }
            for (SlotProfile slot : new ArrayList<>(assignedSlots.values())) {
                String sequence = slot.getSequence();
                UnclaimedSlot pending = unclaimed.get(sequence);
                if (pending != null && Objects.equals(candidates.get(sequence), pending.since)) {
                    if (owned.contains(sequence)) {
                        pending.ownershipVerifiedBy = master;
                        pending.since = now;
                    } else {
                        releaseSlot(slot.getOwnerJobID(), slot);
                    }
                }
            }
        }
    }

    @Override
    public void reset() {
        if (!initStatus) {
            synchronized (this) {
                if (!initStatus) {
                    SlotAdmission admission = admission();
                    if (admission != null) {
                        for (SlotProfile slot : assignedSlots.values()) {
                            releaseAdmission(admission, slot);
                        }
                        processRequests.clear();
                        unclaimed.clear();
                    }
                    this.close();
                    init();
                }
            }
        }
    }

    @Override
    public synchronized SlotAndWorkerProfile requestSlot(
            long jobId, ResourceProfile resourceProfile) {
        return requestSlot(jobId, resourceProfile, null);
    }

    @Override
    public synchronized SlotAndWorkerProfile requestSlot(
            long jobId, ResourceProfile resourceProfile, String requestId) {
        return requestSlot(jobId, resourceProfile, requestId, null);
    }

    @Override
    public synchronized SlotAndWorkerProfile requestSlot(
            long jobId, ResourceProfile resourceProfile, String requestId, JobRunIdentity run) {
        return requestSlot(jobId, resourceProfile, requestId, run, null);
    }

    @Override
    public synchronized SlotAndWorkerProfile requestSlot(
            long jobId,
            ResourceProfile resourceProfile,
            String requestId,
            JobRunIdentity run,
            Integer requestedHeapMb) {
        SlotAdmission admission = admission();
        if (admission != null && (run == null || run.getRunId() == null)) {
            throw new IllegalArgumentException("Process slot requires a run ID for job " + jobId);
        }
        initStatus = false;
        if (admission != null && requestId != null) {
            SlotProfile previous = processRequests.get(requestId);
            if (previous != null) {
                String sequence = previous.getSequence();
                SlotAllocation original = contexts.get(sequence).allocation();
                boolean matches =
                        previous.getOwnerJobID() == jobId
                                && Objects.equals(original.requestedHeapMb(), requestedHeapMb)
                                && admission.owns(jobId, run, sequence);
                return new SlotAndWorkerProfile(getWorkerProfile(), matches ? previous : null);
            }
        }
        SlotProfile profile = selectBestMatchSlot(resourceProfile);
        if (profile != null) {
            // A fixed slot can return to the same job after release, so every assignment needs a
            // new identity instead of reusing the worker-service sequence.
            String sequence =
                    SlotRequestId.allocation(nodeEngine.getLocalMember().getUuid(), requestId);
            long leaseHardLimitMillis = 0;
            if (admission != null) {
                leaseHardLimitMillis = admission.leaseHardLimitMillis();
                if (leaseHardLimitMillis <= 0) {
                    throw new IllegalStateException("Invalid process lease limit for job " + jobId);
                }
                if (!admission.reserve(jobId, run, sequence, requestedHeapMb)) {
                    return new SlotAndWorkerProfile(getWorkerProfile(), null);
                }
            }
            if (admission != null || !config.isDynamicSlot()) {
                // Do not mutate a previous response retained by a same-member coordinator.
                profile =
                        new SlotProfile(
                                profile.getWorker(),
                                profile.getSlotID(),
                                profile.getResourceProfile(),
                                sequence,
                                leaseHardLimitMillis);
            }
            profile.assign(jobId, sequence);
            if (admission != null && requestId != null) {
                processRequests.put(requestId, profile);
                unclaimed.put(sequence, new UnclaimedSlot(SlotRequestId.issuer(requestId)));
            }
            assignedResource.accumulateAndGet(profile.getResourceProfile(), ResourceProfile::merge);
            unassignedResource.accumulateAndGet(
                    profile.getResourceProfile(), ResourceProfile::subtract);
            unassignedSlots.remove(profile.getSlotID());
            assignedSlots.put(profile.getSlotID(), profile);
            contexts.put(
                    sequence,
                    new SlotContext(
                            profile.getSlotID(),
                            taskExecutionService,
                            run,
                            new SlotAllocation(jobId, sequence, requestedHeapMb)));
        }
        LOGGER.fine(
                String.format(
                        "received slot request, jobID: %d, resource profile: %s, return: %s",
                        jobId, resourceProfile, profile));
        return new SlotAndWorkerProfile(getWorkerProfile(), profile);
    }

    @Override
    public synchronized boolean confirmSlot(SlotProfile slot) {
        SlotProfile assigned = assignedSlots.get(slot.getSlotID());
        if (!slot.equals(assigned)
                || slot.getOwnerJobID() != assigned.getOwnerJobID()
                || slot.getLeaseHardLimitMillis() != assigned.getLeaseHardLimitMillis()) {
            return false;
        }
        UnclaimedSlot pending = unclaimed.get(slot.getSequence());
        if (pending != null) {
            pending.confirmed = true;
            pending.checkRequestedBy = null;
            // Invalidate any ownership check taken before confirmation.
            pending.since = System.nanoTime();
        }
        return true;
    }

    @Override
    public synchronized SlotContext getSlotContext(SlotProfile slotProfile) {
        // A restored task may reuse the same slot and job ID. Reject the earlier allocation
        // before it can register a task group in place of the restored execution.
        if (!slotProfile.equals(assignedSlots.get(slotProfile.getSlotID()))) {
            throw new WrongTargetSlotException("Expired slot allocation " + slotProfile);
        }
        SlotContext context = contexts.get(slotProfile.getSequence());
        if (context == null) {
            throw new WrongTargetSlotException(
                    "Unknown slot in slot service, slot profile: " + slotProfile);
        }
        if (admission() != null) {
            unclaimed.remove(slotProfile.getSequence());
        }
        return context;
    }

    @Override
    public synchronized SlotAllocation allocation(String sequence) {
        SlotContext context = contexts.get(sequence);
        return context == null ? null : context.allocation();
    }

    @Override
    public synchronized boolean isSlotAssigned(String sequence) {
        return contexts.containsKey(sequence);
    }

    /** Use the owner captured when the Worker granted this exact sequence, even during reset. */
    private void releaseAdmission(SlotAdmission admission, SlotProfile slot) {
        String sequence = slot.getSequence();
        SlotContext owner = contexts.get(sequence);
        if (owner == null) {
            throw new WrongTargetSlotException("Unknown slot allocation " + sequence);
        }
        admission.releaseSlot(slot.getOwnerJobID(), owner.run(), sequence);
    }

    @Override
    public synchronized void releaseSlot(long jobId, SlotProfile profile) {
        LOGGER.info(
                String.format(
                        "received slot release request, jobID: %d, slot: %s", jobId, profile));
        SlotAdmission admission = admission();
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
        if (admission != null) {
            releaseAdmission(admission, assignedSlot);
            processRequests.values().remove(assignedSlot);
            unclaimed.remove(assignedSlot.getSequence());
        }
        // Local coordinator calls can retain this very object as evidence of the grant.
        // Publish a separate free slot without mutating a snapshot already in flight.
        if (!config.isDynamicSlot()) {
            unassignedSlots.put(
                    assignedSlot.getSlotID(),
                    new SlotProfile(
                            assignedSlot.getWorker(),
                            assignedSlot.getSlotID(),
                            assignedSlot.getResourceProfile(),
                            slotServiceSequence));
        }
        assignedSlots.remove(assignedSlot.getSlotID());
        contexts.remove(assignedSlot.getSequence());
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
        SlotAdmission admission = admission();
        WorkerProfile workerProfile = new WorkerProfile(nodeEngine.getThisAddress());
        workerProfile.setProfile(getNodeResource());
        workerProfile.setAssignedSlots(assignedSlots.values().toArray(new SlotProfile[0]));
        workerProfile.setUnassignedSlots(unassignedSlots.values().toArray(new SlotProfile[0]));
        workerProfile.setUnassignedResource(unassignedResource.get());
        workerProfile.setAttributes(nodeEngine.getLocalMember().getAttributes());
        workerProfile.setDynamicSlot(config.isDynamicSlot());
        if (admission != null) {
            admission.describe(workerProfile);
            for (String sequence : unclaimed.keySet()) {
                workerProfile.markUnclaimed(contexts.get(sequence).getSlotID());
            }
        } else {
            workerProfile.recordSnapshot(
                    nodeEngine.getLocalMember().getUuid().toString(), ++snapshotSequence);
        }
        return workerProfile;
    }

    private ResourceProfile getNodeResource() {
        return new ResourceProfile(CPU.of(0), Memory.of(Runtime.getRuntime().maxMemory()));
    }

    public <E> InvocationFuture<E> sendToMaster(Operation operation) {
        return NodeEngineUtil.sendOperationToMasterNode(nodeEngine, operation);
    }

    private SystemLoadInfo getSystemLoadInfo() {
        SlotAdmission admission = admission();
        return admission == null ? localLoad() : admission.heartbeatLoad(this::localLoad);
    }

    private SystemLoadInfo localLoad() {
        return new SystemLoadInfo(getMemPercentage(), getCpuPercentage());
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
