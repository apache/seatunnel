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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.engine.common.Constant;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

@Slf4j
public abstract class AbstractResourceManager implements ResourceManager {

    private static final long DEFAULT_WORKER_CHECK_INTERVAL = 500;

    /**
     * How often the active master compares the stored worker group definition with the one it works
     * with, see {@link WorkerGroupManager#refresh()}.
     */
    static final long WORKER_GROUP_CHECK_INTERVAL_MILLIS = 5_000;

    @Getter public final ConcurrentMap<Address, WorkerProfile> registerWorker;

    protected final NodeEngine nodeEngine;

    private final ExecutionMode mode;

    @Getter private final EngineConfig engineConfig;

    private volatile boolean isRunning = true;

    private final Object retrySchedulerLock = new Object();

    private ScheduledExecutorService retryScheduler;

    private final Set<PendingSlotRequestRetry> pendingSlotRequestRetries = new HashSet<>();

    @Getter private final SlotAllocationStrategy slotAllocationStrategy;

    private final FixedSlotReservations fixedSlotReservations = new FixedSlotReservations();

    /**
     * Refresh round opened by the caller for one resource pre-apply round. Handlers created on the
     * same thread while a round is active share its gate, so all task-group requests and their
     * retries perform at most one live-profile refresh sweep per round.
     */
    private final ThreadLocal<WorkerProfileRefreshRound> activeRefreshRound = new ThreadLocal<>();

    @Getter private final WorkerGroupManager workerGroupManager;

    /** Runs the periodic worker group check; null while it is not running. Guarded by this. */
    private ScheduledExecutorService workerGroupCheck;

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
        syncExistingWorkerProfiles();
        // A resource manager is created each time this node becomes the active master, so this
        // is where a new master picks up the worker groups the previous master stored. It is the
        // last step: taking the groups over stores a version, and an initialization that fails
        // after that is repeated with a new resource manager, which stores another one.
        workerGroupManager.load();
        startWorkerGroupCheck();
    }

    /**
     * Starts the periodic comparison of the stored worker group definition with the one this master
     * works with. It runs on a thread of its own until this resource manager is closed, so that a
     * slow read of the cluster state holds up nothing else. Nothing is started while worker groups
     * are disabled.
     */
    synchronized void startWorkerGroupCheck() {
        if (!isRunning || workerGroupCheck != null || !workerGroupManager.isEnabled()) {
            return;
        }
        workerGroupCheck =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "seatunnel-worker-group-check");
                            thread.setDaemon(true);
                            return thread;
                        });
        workerGroupCheck.scheduleWithFixedDelay(
                this::checkWorkerGroups,
                WORKER_GROUP_CHECK_INTERVAL_MILLIS,
                WORKER_GROUP_CHECK_INTERVAL_MILLIS,
                TimeUnit.MILLISECONDS);
    }

    /**
     * Stops the periodic worker group check. It can be started again.
     *
     * @return true if the check was running
     */
    synchronized boolean stopWorkerGroupCheck() {
        if (workerGroupCheck == null) {
            return false;
        }
        workerGroupCheck.shutdownNow();
        workerGroupCheck = null;
        return true;
    }

    private void checkWorkerGroups() {
        try {
            workerGroupManager.refresh();
        } catch (RuntimeException e) {
            if (isRunning) {
                // The next run tries again. Until then this master goes on with the definition it
                // has, as it does when a change cannot be stored.
                log.warn(
                        "The stored worker group definition could not be compared with the one in "
                                + "use. It is compared again in {} ms: {}",
                        WORKER_GROUP_CHECK_INTERVAL_MILLIS,
                        e.toString());
                log.debug("Failed worker group check", e);
            }
        }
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

    /**
     * Opens a round whose handlers share one live-profile refresh gate. The caller must invoke
     * {@link #endWorkerProfileRefreshRound()} in a {@code finally} block. Calling this while a
     * round is already active replaces it for the current thread.
     *
     * <p>Used by {@code JobMaster#preApplyResources} so a genuine shortage costs at most one sync
     * sweep per scheduling round instead of one sweep per task group and retry attempt.
     */
    public void beginWorkerProfileRefreshRound() {
        activeRefreshRound.set(new WorkerProfileRefreshRound());
    }

    /** Closes the round opened by {@link #beginWorkerProfileRefreshRound()}. */
    public void endWorkerProfileRefreshRound() {
        activeRefreshRound.remove();
    }

    /**
     * Returns the gate for the refresh round active on this thread, or a fresh single-use gate when
     * the caller did not open a round (direct {@link #applyResources} calls).
     */
    WorkerProfileRefreshRound currentWorkerProfileRefreshRound() {
        WorkerProfileRefreshRound round = activeRefreshRound.get();
        return round != null ? round : new WorkerProfileRefreshRound();
    }

    /**
     * Once-only gate for live worker-profile refresh sweeps. Shared by every {@link
     * ResourceRequestHandler} created inside one pre-apply round, including their retry attempts.
     */
    static final class WorkerProfileRefreshRound {
        private final AtomicBoolean refreshed = new AtomicBoolean();

        boolean tryStartRefresh() {
            return refreshed.compareAndSet(false, true);
        }
    }

    /**
     * Fetches the live {@link WorkerProfile} from {@code worker} via {@link
     * SyncWorkerProfileOperation} and publishes it through {@link #heartbeat}.
     *
     * <p>Used when a fixed-slot pre-check fails against a cached heartbeat snapshot that may lag
     * behind the worker (for example a delayed heartbeat after slot release). Must not be called
     * while holding {@link #fixedSlotReservationLock()}.
     *
     * @return the live profile, or {@code null} when the member is gone, this manager has no {@link
     *     NodeEngine}, the worker is not a slot service, or the sync fails
     */
    WorkerProfile syncLiveWorkerProfile(Address worker) {
        if (worker == null || nodeEngine == null) {
            return null;
        }
        if (nodeEngine.getClusterService().getMember(worker) == null) {
            return null;
        }
        try {
            WorkerProfile profile =
                    (WorkerProfile) sendToMember(new SyncWorkerProfileOperation(), worker).join();
            if (profile != null) {
                heartbeat(profile);
            }
            return profile;
        } catch (Exception e) {
            log.warn("Failed to sync live worker profile from {}: {}", worker, e.getMessage());
            return null;
        }
    }

    @Override
    public CompletableFuture<SlotProfile> applyResource(
            long jobId, ResourceProfile resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        return applyResource(jobId, resourceProfile, tagFilter, null);
    }

    @Override
    public CompletableFuture<SlotProfile> applyResource(
            long jobId,
            ResourceProfile resourceProfile,
            Map<String, String> tagFilter,
            String workerGroup)
            throws NoEnoughResourceException {
        CompletableFuture<SlotProfile> completableFuture = new CompletableFuture<>();
        applyResources(jobId, Collections.singletonList(resourceProfile), tagFilter, workerGroup)
                .whenComplete(
                        (profile, error) -> {
                            try {
                                if (error != null) {
                                    completableFuture.completeExceptionally(error);
                                    return;
                                }
                                if (profile == null
                                        || profile.isEmpty()
                                        || profile.get(0) == null) {
                                    completableFuture.completeExceptionally(
                                            new NoEnoughResourceException(
                                                    "Empty slot allocation result for job "
                                                            + jobId));
                                    return;
                                }
                                SlotProfile slot = profile.get(0);
                                if (!completableFuture.complete(slot)) {
                                    releaseOrphanedSlot(jobId, slot);
                                }
                            } catch (Throwable t) {
                                completableFuture.completeExceptionally(t);
                            }
                        });
        return completableFuture;
    }

    private void releaseOrphanedSlot(long jobId, SlotProfile slot) {
        try {
            ResourceRequestHandler.releaseResourceWithRetry(
                            this, jobId, slot, Constant.OPERATION_RETRY_TIME)
                    .whenComplete(
                            (ignored, releaseError) -> {
                                if (releaseError != null) {
                                    log.warn(
                                            "Failed to release slot {} after cancelled applyResource for job {}",
                                            slot.getSlotID(),
                                            jobId,
                                            releaseError);
                                }
                            });
        } catch (Throwable t) {
            log.warn(
                    "Failed to release slot {} after cancelled applyResource for job {}",
                    slot.getSlotID(),
                    jobId,
                    t);
        }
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
        Address workerAddress = event.getMember().getAddress();
        registerWorker.remove(workerAddress);
        releaseFixedSlotReservationsForWorker(workerAddress);
    }

    @Override
    public void resetSlotAllocationState(long jobId) {
        slotAllocationStrategy.resetJobState(jobId);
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
        Map<String, String> frozenTagFilter = copyTagFilter(tagFilter);
        ConcurrentMap<Address, WorkerProfile> matchedWorker = filterWorkerByTag(frozenTagFilter);
        if (matchedWorker.isEmpty()) {
            log.error("No matched worker with tag filter {}.", frozenTagFilter);
            throw new NoEnoughResourceException();
        }
        return new ResourceRequestHandler(
                        jobId,
                        resourceProfile,
                        () -> filterWorkerByTag(frozenTagFilter),
                        this,
                        slotAllocationStrategy)
                .request(frozenTagFilter);
    }

    static Map<String, String> copyTagFilter(Map<String, String> tagFilter) {
        if (tagFilter == null) {
            return null;
        }
        if (tagFilter.isEmpty()) {
            return Collections.emptyMap();
        }
        return Collections.unmodifiableMap(new HashMap<>(tagFilter));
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
     * <p>The candidates are read again for every attempt, so a retry asks the workers that are
     * members of the group by then, with the profiles they reported back in the meantime.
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
        // A retry runs later on another thread, so it must not see a filter the caller changed.
        Map<String, String> frozenTagFilter = copyTagFilter(tagFilter);
        Supplier<ConcurrentMap<Address, WorkerProfile>> candidateWorkers =
                () ->
                        filterWorkerByGroupAndTag(group, frozenTagFilter).stream()
                                .collect(
                                        Collectors.toConcurrentMap(
                                                WorkerProfile::getAddress, worker -> worker));
        if (candidateWorkers.get().isEmpty()) {
            // Recoverable: with the WAIT strategy the job is retried until a member registers.
            log.warn(
                    "No registered worker is a member of worker group {} and matches tag filter {}.",
                    group,
                    frozenTagFilter);
            throw new NoEnoughResourceException(
                    String.format(
                            "No registered worker is a member of worker group '%s' and matches tag filter %s",
                            group, frozenTagFilter));
        }
        return new ResourceRequestHandler(
                        jobId,
                        resourceProfile,
                        candidateWorkers,
                        this,
                        slotAllocationStrategy,
                        group)
                .request(frozenTagFilter);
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

    /**
     * Detaches pending retries atomically with shutdown, then notifies callers outside both locks.
     */
    @Override
    public final void close() {
        List<PendingSlotRequestRetry> toCancel;
        ScheduledExecutorService schedulerToShutdown;
        // Both standalone and application managers synchronize init() on this instance.
        synchronized (this) {
            synchronized (retrySchedulerLock) {
                if (!isRunning) {
                    return;
                }
                isRunning = false;
                toCancel = new ArrayList<>(pendingSlotRequestRetries);
                pendingSlotRequestRetries.clear();
                schedulerToShutdown = retryScheduler;
            }
            stopWorkerGroupCheck();
        }

        Throwable failure = null;
        try {
            for (PendingSlotRequestRetry pending : toCancel) {
                try {
                    pending.cancelScheduledFuture();
                } catch (Throwable t) {
                    failure = accumulateFailure(failure, t);
                }
            }
            if (schedulerToShutdown != null) {
                try {
                    schedulerToShutdown.shutdown();
                } catch (Throwable t) {
                    failure = accumulateFailure(failure, t);
                }
            }
            failure = failCancelledSlotRequestRetries(toCancel, failure);
        } finally {
            try {
                synchronized (this) {
                    closeResourceManager();
                }
            } catch (Throwable t) {
                failure = accumulateFailure(failure, t);
            }
        }
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        if (failure != null) {
            throw new IllegalStateException("Could not close resource manager", failure);
        }
    }

    private static Throwable accumulateFailure(Throwable primary, Throwable next) {
        if (primary == null) {
            return next;
        }
        if (primary != next) {
            primary.addSuppressed(next);
        }
        return primary;
    }

    boolean isRunning() {
        return isRunning;
    }

    /**
     * Atomically verifies that this resource manager is still running and commits a terminal
     * slot-allocation decision under {@code retrySchedulerLock}. Callers must publish external
     * completions and execute rollback outside this lock.
     *
     * @param commitAction idempotent state transition executed only while this manager is running
     * @return {@code true} if this manager was running and {@code commitAction} succeeded
     */
    boolean tryCommitSlotAllocation(BooleanSupplier commitAction) {
        synchronized (retrySchedulerLock) {
            if (!isRunning) {
                return false;
            }
            return commitAction.getAsBoolean();
        }
    }

    /**
     * Schedules an asynchronous slot-request retry after the given backoff delay. If this resource
     * manager is already closed or closes before the retry runs, {@code onClosed} is invoked
     * instead so callers complete cleanly. Unexpected task failures also reach this callback.
     *
     * @param delayMillis backoff delay in milliseconds
     * @param retryTask task that initiates the next slot-request attempt
     * @param onClosed callback invoked if the resource manager closes before the retry executes
     */
    void scheduleSlotRequestRetry(
            long delayMillis, Runnable retryTask, Consumer<Throwable> onClosed) {
        PendingSlotRequestRetry pending = new PendingSlotRequestRetry(retryTask, onClosed);
        synchronized (retrySchedulerLock) {
            if (isRunning) {
                if (retryScheduler == null) {
                    retryScheduler = createRetryScheduler();
                }
                // A zero-delay task cannot claim the entry until this lock is released.
                pending.scheduledFuture =
                        retryScheduler.schedule(
                                () -> runScheduledSlotRequestRetry(pending),
                                Math.max(0L, delayMillis),
                                TimeUnit.MILLISECONDS);
                pendingSlotRequestRetries.add(pending);
                return;
            }
        }
        pending.onClosed.accept(
                new IllegalStateException("Resource manager has already been closed"));
    }

    @VisibleForTesting
    int getPendingSlotRequestRetryCount() {
        synchronized (retrySchedulerLock) {
            return pendingSlotRequestRetries.size();
        }
    }

    private void runScheduledSlotRequestRetry(PendingSlotRequestRetry pending) {
        boolean claimed;
        boolean running;
        synchronized (retrySchedulerLock) {
            claimed = pendingSlotRequestRetries.remove(pending);
            running = isRunning;
        }
        if (!claimed) {
            // close() owns the notification for any retry it detached.
            return;
        }
        if (!running) {
            dispatchRetryFailure(
                    pending, new IllegalStateException("Resource manager has already been closed"));
            return;
        }
        try {
            // Offload retry execution so user callbacks or synchronous completions never stall the
            // single shared timer thread.
            CompletableFuture.EXECUTOR.execute(
                    () -> {
                        if (!isRunning) {
                            pending.onClosed.accept(
                                    new IllegalStateException(
                                            "Resource manager has already been closed"));
                            return;
                        }
                        try {
                            pending.retryTask.run();
                        } catch (Throwable t) {
                            pending.onClosed.accept(t);
                        }
                    });
        } catch (Throwable t) {
            pending.onClosed.accept(t);
        }
    }

    private void dispatchRetryFailure(PendingSlotRequestRetry pending, Throwable failure) {
        try {
            CompletableFuture.EXECUTOR.execute(() -> pending.onClosed.accept(failure));
        } catch (Throwable dispatchError) {
            if (dispatchError != failure) {
                failure.addSuppressed(dispatchError);
            }
            pending.onClosed.accept(failure);
        }
    }

    private Throwable failCancelledSlotRequestRetries(
            List<PendingSlotRequestRetry> toCancel, Throwable failure) {
        for (PendingSlotRequestRetry pending : toCancel) {
            try {
                pending.onClosed.accept(
                        new IllegalStateException("Resource manager has already been closed"));
            } catch (Throwable t) {
                failure = accumulateFailure(failure, t);
            }
        }
        return failure;
    }

    private ScheduledExecutorService createRetryScheduler() {
        ScheduledThreadPoolExecutor scheduler =
                new ScheduledThreadPoolExecutor(
                        1,
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable, "seatunnel-resource-manager-retry-scheduler");
                            thread.setDaemon(true);
                            thread.setContextClassLoader(
                                    AbstractResourceManager.class.getClassLoader());
                            return thread;
                        });
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    private static final class PendingSlotRequestRetry {
        private final Runnable retryTask;
        private final Consumer<Throwable> onClosed;
        private ScheduledFuture<?> scheduledFuture;

        private PendingSlotRequestRetry(Runnable retryTask, Consumer<Throwable> onClosed) {
            this.retryTask = retryTask;
            this.onClosed = onClosed;
        }

        private void cancelScheduledFuture() {
            scheduledFuture.cancel(false);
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

    /**
     * Lock that makes fixed-slot selection and reservation atomic across resource handlers.
     *
     * <p>Hold this lock while choosing a worker and reserving one of its unassigned slots.
     * Releasing a reservation does not require the lock.
     */
    Object fixedSlotReservationLock() {
        return fixedSlotReservations.lock();
    }

    /**
     * Whether {@code worker} has a fixed slot that satisfies {@code required} and is not already
     * reserved for an in-flight request.
     */
    boolean hasUnreservedFixedSlot(WorkerProfile worker, ResourceProfile required) {
        return fixedSlotReservations.hasMatchingSlot(worker, required, System.nanoTime());
    }

    /**
     * Reserves one matching fixed slot on {@code worker}. Caller must hold {@link
     * #fixedSlotReservationLock()}.
     *
     * @return the reservation (slot + ownership token), or {@code null} when no matching slot is
     *     free to reserve
     */
    FixedSlotReservations.FixedSlotReservation reserveFixedSlot(
            WorkerProfile worker, ResourceProfile required) {
        return fixedSlotReservations.tryReserve(worker, required, System.nanoTime());
    }

    /**
     * Drops the in-flight lease only when {@code reservation} still owns it. Idempotent for a late
     * or duplicate callback: a replacement lease at the same key is left untouched.
     */
    void releaseFixedSlotReservation(FixedSlotReservations.FixedSlotReservation reservation) {
        fixedSlotReservations.release(reservation);
    }

    boolean isFixedSlotReserved(Address worker, int slotId) {
        return fixedSlotReservations.isReserved(worker, slotId, System.nanoTime());
    }

    /**
     * Test hook. Installs a lease with an explicit deadline and returns its ownership token. A
     * deadline in the past is treated as not reserved on the next read.
     */
    FixedSlotReservations.FixedSlotReservation reserveFixedSlotUntil(
            Address worker, int slotId, long untilNanos) {
        return fixedSlotReservations.reserveUntil(worker, slotId, untilNanos);
    }

    /** Test hook. Rewrites a lease deadline without changing its ownership token. */
    void overrideFixedSlotReservationDeadline(
            FixedSlotReservations.FixedSlotReservation reservation, long untilNanos) {
        fixedSlotReservations.overrideDeadline(reservation, untilNanos);
    }

    /** Same membership-removal path as {@link #memberRemoved}. */
    void releaseFixedSlotReservationsForWorker(Address worker) {
        fixedSlotReservations.releaseWorker(worker);
    }

    int fixedSlotReservationCount() {
        return fixedSlotReservations.activeCount(System.nanoTime());
    }
}
