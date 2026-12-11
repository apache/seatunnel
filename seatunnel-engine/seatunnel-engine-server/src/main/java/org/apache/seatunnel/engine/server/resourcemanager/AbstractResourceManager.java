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

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.common.statestore.workergroup.WorkerGroupStateStore;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotRatioStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupManager;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Collectors;

@Slf4j
public abstract class AbstractResourceManager implements ResourceManager {

    private static final long DEFAULT_WORKER_CHECK_INTERVAL = 500;

    @Getter public final ConcurrentMap<Address, WorkerProfile> registerWorker;

    protected final NodeEngine nodeEngine;

    private final ExecutionMode mode;

    @Getter private final EngineConfig engineConfig;

    private volatile boolean isRunning = true;

    @Getter private final SlotAllocationStrategy slotAllocationStrategy;

    @Getter private final WorkerGroupManager workerGroupManager;

    // Track master-side slot request cost without changing allocation behavior.
    private final AtomicLong requestSlotOperationSuccessCount = new AtomicLong();
    private final AtomicLong requestSlotOperationNoSlotCount = new AtomicLong();
    private final AtomicLong requestSlotOperationFailureCount = new AtomicLong();
    private final AtomicLong requestSlotOperationLastInvocationLatencyMs = new AtomicLong();
    private final AtomicLong requestSlotOperationMaxInvocationLatencyMs = new AtomicLong();

    public AbstractResourceManager(NodeEngine nodeEngine, EngineConfig engineConfig) {
        this.registerWorker = new ConcurrentHashMap<>();
        this.nodeEngine = nodeEngine;
        this.engineConfig = engineConfig;
        this.mode = engineConfig.getMode();
        WorkerGroupConfig workerGroupConfig = engineConfig.getWorkerGroupConfig();
        this.workerGroupManager =
                new WorkerGroupManager(
                        workerGroupConfig != null && workerGroupConfig.isEnabled(),
                        this::workerGroupStore);

        switch (engineConfig.getSlotServiceConfig().getAllocateStrategy()) {
            case SYSTEM_LOAD:
                this.slotAllocationStrategy = new SystemLoadStrategy();
                break;
            case SLOT_RATIO:
                this.slotAllocationStrategy = new SlotRatioStrategy();
                break;
            case RANDOM:
            default:
                this.slotAllocationStrategy = new RandomStrategy();
                break;
        }
    }

    @Override
    public void init() {
        if (!isRunning) {
            throw new IllegalStateException("Resource manager has already been closed");
        }
        // A resource manager is created each time this node becomes the active master, so this
        // is where a new master picks up the worker groups the previous master stored.
        workerGroupManager.load();
        syncExistingWorkerProfiles();
    }

    /** Resolves the store of the worker group definition from the engine state stores. */
    private WorkerGroupStateStore workerGroupStore() {
        SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
        return server.getEngineContext().getStateStores().workerGroupStore();
    }

    /**
     * Synchronizes profiles from Engine workers that are already cluster members when this resource
     * manager starts.
     *
     * <p>This method does not request or create worker processes. Kubernetes resource managers
     * launch those processes through their platform drivers. Newly joined workers register later
     * through the normal worker heartbeat path; this startup synchronization only prevents an
     * existing member from being absent from the master-side registry until its next heartbeat.
     */
    protected void syncExistingWorkerProfiles() {
        log.info("Synchronizing existing worker profiles");
        List<Address> aliveNode =
                nodeEngine.getClusterService().getMembers().stream()
                        .map(Member::getAddress)
                        .collect(Collectors.toList());
        log.info("init live nodes: {}", aliveNode);
        List<CompletableFuture<Void>> futures =
                aliveNode.stream()
                        .map(
                                node ->
                                        sendToMember(new SyncWorkerProfileOperation(), node)
                                                .thenAccept(
                                                        p -> {
                                                            if (p != null) {
                                                                registerWorker.put(
                                                                        node, (WorkerProfile) p);
                                                                log.info(
                                                                        "received new worker register: "
                                                                                + ((WorkerProfile)
                                                                                                p)
                                                                                        .getAddress());
                                                            }
                                                        }))
                        .collect(Collectors.toList());
        futures.forEach(CompletableFuture::join);

        log.info("registerWorker: {}", registerWorker);
    }

    @Override
    public CompletableFuture<SlotProfile> applyResource(
            long jobId, ResourceProfile resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        CompletableFuture<SlotProfile> completableFuture = new CompletableFuture<>();
        applyResources(jobId, Collections.singletonList(resourceProfile), tagFilter)
                .whenComplete(
                        (profile, error) -> {
                            if (error != null) {
                                completableFuture.completeExceptionally(error);
                            } else {
                                completableFuture.complete(profile.get(0));
                            }
                        });
        return completableFuture;
    }

    private void waitingWorkerRegister() {
        if (ExecutionMode.LOCAL.equals(mode)) {
            // Local mode, should wait worker(master node) register.
            try {
                while (registerWorker.isEmpty() && isRunning) {
                    log.info("waiting current worker register to resource manager...");
                    Thread.sleep(DEFAULT_WORKER_CHECK_INTERVAL);
                }
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public void memberRemoved(MembershipServiceEvent event) {
        log.warn(
                "Node heartbeat timeout, disconnected for resource manager. "
                        + "Node Address: "
                        + event.getMember().getAddress());
        registerWorker.remove(event.getMember().getAddress());
    }

    @Override
    public CompletableFuture<List<SlotProfile>> applyResources(
            long jobId, List<ResourceProfile> resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        if (workerGroupManager.isEnabled()) {
            // A request that does not name a group uses the built-in one, so that workers excluded
            // from it stay reserved for their groups.
            return applyResourcesInWorkerGroup(
                    jobId, resourceProfile, tagFilter, WorkerGroupManager.DEFAULT_GROUP);
        }
        waitingWorkerRegister();
        ConcurrentMap<Address, WorkerProfile> matchedWorker = filterWorkerByTag(tagFilter);
        if (matchedWorker.isEmpty()) {
            log.error("No matched worker with tag filter {}.", tagFilter);
            throw new NoEnoughResourceException();
        }
        return new ResourceRequestHandler(
                        jobId, resourceProfile, matchedWorker, this, slotAllocationStrategy)
                .request(tagFilter);
    }

    @Override
    public CompletableFuture<SlotProfile> applyResource(
            long jobId,
            ResourceProfile resourceProfile,
            Map<String, String> tagFilter,
            String workerGroup)
            throws NoEnoughResourceException {
        if (!workerGroupManager.isEnabled()) {
            return applyResource(jobId, resourceProfile, tagFilter);
        }
        CompletableFuture<SlotProfile> completableFuture = new CompletableFuture<>();
        applyResourcesInWorkerGroup(
                        jobId, Collections.singletonList(resourceProfile), tagFilter, workerGroup)
                .whenComplete(
                        (profile, error) -> {
                            if (error != null) {
                                completableFuture.completeExceptionally(error);
                            } else {
                                completableFuture.complete(profile.get(0));
                            }
                        });
        return completableFuture;
    }

    @Override
    public CompletableFuture<List<SlotProfile>> applyResources(
            long jobId,
            List<ResourceProfile> resourceProfile,
            Map<String, String> tagFilter,
            String workerGroup)
            throws NoEnoughResourceException {
        if (!workerGroupManager.isEnabled()) {
            return applyResources(jobId, resourceProfile, tagFilter);
        }
        return applyResourcesInWorkerGroup(jobId, resourceProfile, tagFilter, workerGroup);
    }

    /**
     * Requests slots from the workers that are members of a worker group and match the tag filter.
     *
     * <p>The candidates are evaluated again for every slot and every retry. This keeps a request
     * that is still in flight from using a stale view of worker capacity, and applies the worker
     * profiles that the workers report back while the request runs.
     */
    private CompletableFuture<List<SlotProfile>> applyResourcesInWorkerGroup(
            long jobId,
            List<ResourceProfile> resourceProfile,
            Map<String, String> tagFilter,
            String workerGroup)
            throws NoEnoughResourceException {
        waitingWorkerRegister();
        String group = WorkerGroupManager.normalize(workerGroup);
        String holdReason = workerGroupManager.getStatus().getPlacementHoldReason();
        if (holdReason != null) {
            // Recoverable: with the WAIT strategy the job is retried until placement is resumed.
            log.warn("Job {} gets no slot in worker group {}: {}", jobId, group, holdReason);
            throw new NoEnoughResourceException(holdReason);
        }
        Supplier<Collection<WorkerProfile>> candidateWorkers =
                () -> filterWorkerByGroupAndTag(group, tagFilter);
        if (candidateWorkers.get().isEmpty()) {
            // Recoverable: with the WAIT strategy the job is retried until a member registers.
            log.warn(
                    "No registered worker is a member of worker group {} and matches tag filter {}.",
                    group,
                    tagFilter);
            throw new NoEnoughResourceException(
                    String.format(
                            "No registered worker is a member of worker group '%s' and matches tag filter %s",
                            group, tagFilter));
        }
        return new ResourceRequestHandler(
                        jobId,
                        resourceProfile,
                        candidateWorkers,
                        this,
                        slotAllocationStrategy,
                        group)
                .request(tagFilter);
    }

    /**
     * Returns the registered workers a job may use: members of its worker group that also match its
     * tag filter.
     *
     * <p>The owner of a duplicated worker name is resolved over all registered workers before the
     * tag filter is applied, so a worker that lost its name cannot regain it through the tags.
     *
     * @param workerGroup worker group named by the job; null means the built-in default group
     * @param tagFilter required worker attributes; null or empty matches all registered workers
     * @return a new collection of matching worker profiles
     */
    public Collection<WorkerProfile> filterWorkerByGroupAndTag(
            String workerGroup, Map<String, String> tagFilter) {
        ConcurrentMap<Address, WorkerProfile> tagMatchedWorker = filterWorkerByTag(tagFilter);
        return workerGroupManager
                .filterMembers(workerGroup, registerWorker.values(), this::clusterJoinOrder)
                .stream()
                .filter(worker -> tagMatchedWorker.containsKey(worker.getAddress()))
                .collect(Collectors.toList());
    }

    /**
     * Tells whether workers that granted slots are still members of the job's worker group.
     *
     * <p>Membership can change between the slot request and the deployment. The check reads one
     * definition, so it either sees a change completely or not at all: a placement that passes was
     * confirmed before the change took effect.
     */
    @Override
    public boolean isPlacementInWorkerGroup(String workerGroup, Collection<Address> workers) {
        if (!workerGroupManager.isEnabled() || workers.isEmpty()) {
            return true;
        }
        Set<Address> members =
                workerGroupManager
                        .filterMembers(workerGroup, registerWorker.values(), this::clusterJoinOrder)
                        .stream()
                        .map(WorkerProfile::getAddress)
                        .collect(Collectors.toSet());
        for (Address worker : workers) {
            if (!members.contains(worker)) {
                log.info(
                        "Worker {} granted a slot but is no longer a registered member of worker "
                                + "group {}.",
                        worker,
                        WorkerGroupManager.normalize(workerGroup));
                return false;
            }
        }
        return true;
    }

    /**
     * Resolves which registered worker owns each worker name, see {@link
     * WorkerGroupManager#resolveNameOwners}.
     *
     * @return worker name to the registered worker that is scheduled under that name
     */
    public Map<String, WorkerProfile> getWorkerNameOwners() {
        return workerGroupManager.resolveNameOwners(
                registerWorker.values(), this::clusterJoinOrder);
    }

    /** Member addresses in the order the members joined the cluster, oldest first. */
    private List<Address> clusterJoinOrder() {
        return nodeEngine.getClusterService().getMembers().stream()
                .map(Member::getAddress)
                .collect(Collectors.toList());
    }

    protected boolean supportDynamicWorker() {
        return false;
    }

    /**
     * find new worker in third party resource manager, it returned after worker register successes.
     *
     * @param resourceProfiles the worker should have resource profile list
     */
    protected void findNewWorker(
            List<ResourceProfile> resourceProfiles, Map<String, String> tagFilter) {
        throw new UnsupportedOperationException(
                "Unsupported operation to find new worker in " + this.getClass().getName());
    }

    @Override
    public final synchronized void close() {
        if (!isRunning) {
            return;
        }
        isRunning = false;
        try {
            closeResourceManager();
        } catch (Exception e) {
            throw new IllegalStateException("Could not close resource manager", e);
        }
    }

    /** Adds deployment-specific cleanup to the common idempotent close lifecycle. */
    protected void closeResourceManager() throws Exception {}

    protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
        return new CompletableFuture<>(
                NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, address));
    }

    void recordRequestSlotOperationSuccess(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationSuccessCount.incrementAndGet();
    }

    void recordRequestSlotOperationNoSlot(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationNoSlotCount.incrementAndGet();
    }

    void recordRequestSlotOperationFailure(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationFailureCount.incrementAndGet();
    }

    private void updateRequestSlotOperationLatency(long elapsedMillis) {
        requestSlotOperationLastInvocationLatencyMs.set(elapsedMillis);
        requestSlotOperationMaxInvocationLatencyMs.accumulateAndGet(elapsedMillis, Math::max);
    }

    /** Returns the latest master-side RequestSlotOperation observability snapshot. */
    @Override
    public RequestSlotOperationStats getRequestSlotOperationStats() {
        return new RequestSlotOperationStats(
                requestSlotOperationSuccessCount.get(),
                requestSlotOperationNoSlotCount.get(),
                requestSlotOperationFailureCount.get(),
                requestSlotOperationLastInvocationLatencyMs.get(),
                requestSlotOperationMaxInvocationLatencyMs.get());
    }

    @Override
    public CompletableFuture<Void> releaseResources(long jobId, List<SlotProfile> profiles) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (SlotProfile profile : profiles) {
            futures.add(releaseResource(jobId, profile));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .whenComplete(
                        (r, e) -> {
                            if (e != null) {
                                completableFuture.completeExceptionally(e);
                            } else {
                                completableFuture.complete(null);
                            }
                        });
        return completableFuture;
    }

    @Override
    public CompletableFuture<Void> releaseResource(long jobId, SlotProfile profile) {
        if (nodeEngine.getClusterService().getMember(profile.getWorker()) != null) {
            CompletableFuture<WorkerProfile> future =
                    sendToMember(new ReleaseSlotOperation(jobId, profile), profile.getWorker());
            return future.thenAccept(this::heartbeat);
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public boolean slotActiveCheck(SlotProfile profile) {
        boolean active = false;
        WorkerProfile workerProfile = registerWorker.get(profile.getWorker());
        if (workerProfile != null && workerProfile.getAssignedSlots() != null) {
            active =
                    Arrays.stream(workerProfile.getAssignedSlots())
                            .filter(Objects::nonNull)
                            .anyMatch(
                                    s ->
                                            s.getSlotID() == profile.getSlotID()
                                                    && s.getSequence() != null
                                                    && s.getSequence().equals(profile.getSequence())
                                                    && s.getOwnerJobID()
                                                            == profile.getOwnerJobID());
        }

        if (!active) {
            log.info("received slot active check failed, profile: " + profile);
        } else {
            log.info("received slot active check success, profile: " + profile);
        }
        return active;
    }

    @Override
    public void heartbeat(WorkerProfile workerProfile) {
        if (!registerWorker.containsKey(workerProfile.getAddress())) {
            log.info("received new worker register: " + workerProfile.getAddress());
            sendToMember(new ResetResourceOperation(), workerProfile.getAddress()).join();
            warnIfWorkerNameIsTaken(workerProfile);
        } else {
            log.debug("received worker heartbeat from: " + workerProfile.getAddress());
        }
        registerWorker.put(workerProfile.getAddress(), workerProfile);

        this.updateWorkerLoad(workerProfile);
    }

    /**
     * Warns when a newly registered worker reports a name that another registered worker already
     * uses. Worker groups reference workers by name, so only one of them can be scheduled.
     */
    private void warnIfWorkerNameIsTaken(WorkerProfile workerProfile) {
        if (!workerGroupManager.isEnabled()) {
            return;
        }
        String workerName = WorkerGroupManager.workerName(workerProfile);
        registerWorker.values().stream()
                .filter(other -> !other.getAddress().equals(workerProfile.getAddress()))
                .filter(other -> workerName.equals(WorkerGroupManager.workerName(other)))
                .findFirst()
                .ifPresent(
                        other ->
                                log.warn(
                                        "Worker {} registered with worker name '{}', which worker {} already uses. "
                                                + "Only the one that joined the cluster first is scheduled until it leaves.",
                                        workerProfile.getAddress(),
                                        workerName,
                                        other.getAddress()));
    }

    /** Update worker load info. */
    private void updateWorkerLoad(WorkerProfile workerProfile) {
        if (slotAllocationStrategy instanceof SystemLoadStrategy
                && Objects.nonNull(workerProfile.getSystemLoadInfo())) {
            ((SystemLoadStrategy) slotAllocationStrategy)
                    .updateWorkerLoad(
                            workerProfile.getAddress(), workerProfile.getSystemLoadInfo());
        }
    }

    @Override
    public List<SlotProfile> getUnassignedSlots(Map<String, String> tags) {
        return filterWorkerByTag(tags).values().stream()
                .flatMap(workerProfile -> Arrays.stream(workerProfile.getUnassignedSlots()))
                .collect(Collectors.toList());
    }

    @Override
    public List<SlotProfile> getAssignedSlots(Map<String, String> tags) {
        return filterWorkerByTag(tags).values().stream()
                .flatMap(workerProfile -> Arrays.stream(workerProfile.getAssignedSlots()))
                .collect(Collectors.toList());
    }

    @Override
    public int workerCount(Map<String, String> tags) {
        return filterWorkerByTag(tags).size();
    }

    private ConcurrentMap<Address, WorkerProfile> filterWorkerByTag(Map<String, String> tagFilter) {
        if (tagFilter == null || tagFilter.isEmpty()) {
            return registerWorker;
        }
        return registerWorker.entrySet().stream()
                .filter(
                        e -> {
                            Map<String, String> workerAttr = e.getValue().getAttributes();
                            if (workerAttr == null || workerAttr.isEmpty()) {
                                return false;
                            }
                            boolean match = true;
                            for (Map.Entry<String, String> entry : tagFilter.entrySet()) {
                                if (!workerAttr.containsKey(entry.getKey())
                                        || !workerAttr
                                                .get(entry.getKey())
                                                .equals(entry.getValue())) {
                                    return false;
                                }
                            }
                            return match;
                        })
                .collect(Collectors.toConcurrentMap(Map.Entry::getKey, Map.Entry::getValue));
    }
}
