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
import org.apache.seatunnel.shade.com.google.common.collect.Maps;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotRatioStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ConfirmSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;

@Slf4j
public abstract class AbstractResourceManager implements ResourceManager {

    private static final long DEFAULT_WORKER_CHECK_INTERVAL = 500;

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
    private final ProcessSlotRequests processSlots;
    private final ProcessSlotReleases processReleases;

    /**
     * Refresh round opened by the caller for one resource pre-apply round. Handlers created on the
     * same thread while a round is active share its gate, so all task-group requests and their
     * retries perform at most one live-profile refresh sweep per round.
     */
    private final ThreadLocal<WorkerProfileRefreshRound> activeRefreshRound = new ThreadLocal<>();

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
        Member local = nodeEngine == null ? null : nodeEngine.getLocalMember();
        processSlots = new ProcessSlotRequests(local == null ? null : local.getUuid());
        HazelcastInstance cluster = nodeEngine == null ? null : nodeEngine.getHazelcastInstance();
        processReleases = cluster == null ? null : new ProcessSlotReleases(cluster);
        this.mode = engineConfig.getMode();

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
        if (processReleases != null) {
            CompletableFuture.runAsync(
                    () ->
                            processReleases.discardDeparted(
                                    worker ->
                                            nodeEngine.getClusterService().getMember(worker)
                                                    != null));
        }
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
                                                                publishWorkerProfile(
                                                                        (WorkerProfile) p);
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
            if (profile == null) {
                return null;
            }
            heartbeat(profile);
            // The RPC may have raced a newer heartbeat or a same-address replacement.
            return registerWorker.get(worker);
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
            JobRunIdentity run)
            throws NoEnoughResourceException {
        return applyResource(jobId, resourceProfile, tagFilter, run, null);
    }

    @Override
    public CompletableFuture<SlotProfile> applyResource(
            long jobId,
            ResourceProfile resourceProfile,
            Map<String, String> tagFilter,
            JobRunIdentity run,
            Integer requestedHeapMb)
            throws NoEnoughResourceException {
        CompletableFuture<SlotProfile> completableFuture = new CompletableFuture<>();
        List<ResourceProfile> profiles = Collections.singletonList(resourceProfile);
        (run == null && requestedHeapMb == null
                        ? applyResources(jobId, profiles, tagFilter)
                        : applyResources(jobId, profiles, tagFilter, run, requestedHeapMb))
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
        UUID memberId = event.getMember().getUuid();
        processSlots.workerRemoved(memberId);
        if (processReleases != null) {
            processReleases.discardWorker(memberId);
        }
        // A delayed removal must not evict a replacement already registered at this address.
        WorkerProfile remaining =
                registerWorker.computeIfPresent(
                        workerAddress,
                        (address, current) ->
                                current.hasSnapshotIdentity()
                                                && !current.isSnapshotOf(
                                                        event.getMember().getUuid())
                                        ? current
                                        : null);
        if (remaining == null) {
            releaseFixedSlotReservationsForWorker(workerAddress);
        }
    }

    @Override
    public void resetSlotAllocationState(long jobId) {
        slotAllocationStrategy.resetJobState(jobId);
    }

    @Override
    public CompletableFuture<List<SlotProfile>> applyResources(
            long jobId, List<ResourceProfile> resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        return applyResources(jobId, resourceProfile, tagFilter, null, null);
    }

    @Override
    public CompletableFuture<List<SlotProfile>> applyResources(
            long jobId,
            List<ResourceProfile> resourceProfile,
            Map<String, String> tagFilter,
            JobRunIdentity run,
            Integer requestedHeapMb)
            throws NoEnoughResourceException {
        waitingWorkerRegister();
        Map<String, String> frozenTagFilter = copyTagFilter(tagFilter);
        Map<Address, WorkerProfile> matchedWorker = filterWorkerByTag(frozenTagFilter);
        if (matchedWorker.isEmpty()) {
            log.error("No matched worker with tag filter {}.", frozenTagFilter);
            throw new NoEnoughResourceException();
        }
        return new ResourceRequestHandler(
                        jobId,
                        resourceProfile,
                        () -> filterWorkerByTag(frozenTagFilter),
                        this,
                        slotAllocationStrategy,
                        run,
                        requestedHeapMb)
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

    ProcessSlotRequests processSlots() {
        return processSlots;
    }

    /** A grant is usable only after the Worker acknowledges this exact assignment. */
    CompletableFuture<SlotAndWorkerProfile> confirmProcessSlot(
            long jobId, Address address, String requestId, SlotAndWorkerProfile reply) {
        SlotProfile slot = reply == null ? null : reply.getSlotProfile();
        if (slot == null) {
            return CompletableFuture.completedFuture(reply);
        }
        WorkerProfile snapshot = reply.getWorkerProfile();
        if (!acceptsSnapshot(snapshot)) {
            return CompletableFuture.completedFuture(new SlotAndWorkerProfile(snapshot, null));
        }
        if (slot.getOwnerJobID() != jobId
                || !address.equals(slot.getWorker())
                || !requestId.equals(SlotRequestId.fromAllocation(slot.getSequence()))) {
            CompletableFuture<SlotAndWorkerProfile> failed = new CompletableFuture<>();
            failed.completeExceptionally(
                    new IllegalStateException("Mismatched process slot grant"));
            return failed;
        }
        if (slot.getLeaseHardLimitMillis() <= 0) {
            releaseUnconfirmedSlot(jobId, slot);
            CompletableFuture<SlotAndWorkerProfile> failed = new CompletableFuture<>();
            failed.completeExceptionally(
                    new IllegalStateException(
                            "Process slot grant has no lease hard limit for job " + jobId));
            return failed;
        }
        return new CompletableFuture<>(
                this.<Boolean>sendToMember(new ConfirmSlotOperation(slot), address)
                        .handle(
                                (confirmed, error) -> {
                                    if (error != null) {
                                        releaseUnconfirmedSlot(jobId, slot);
                                        throw error instanceof CompletionException
                                                ? (CompletionException) error
                                                : new CompletionException(error);
                                    }
                                    return Boolean.TRUE.equals(confirmed)
                                            ? reply
                                            : new SlotAndWorkerProfile(snapshot, null);
                                }));
    }

    private void releaseUnconfirmedSlot(long jobId, SlotProfile slot) {
        try {
            releaseResource(jobId, slot)
                    .whenComplete(
                            (ignored, error) -> {
                                if (error != null) {
                                    log.warn(
                                            "Could not release unconfirmed process slot {} on {}",
                                            slot.getSequence(),
                                            slot.getWorker(),
                                            error);
                                }
                            });
        } catch (RuntimeException error) {
            log.warn(
                    "Could not schedule release for unconfirmed process slot {} on {}",
                    slot.getSequence(),
                    slot.getWorker(),
                    error);
        }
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

    /**
     * Relinquish the exact grant before recording the release intent. If recording fails, the next
     * heartbeat can reclaim the abandoned allocation while the Worker still reports it unclaimed.
     * The release RPC still requires a recorded intent for process slots.
     */
    @Override
    public CompletableFuture<Void> releaseResource(long jobId, SlotProfile profile) {
        processSlots.released(jobId, profile);
        Member member = nodeEngine.getClusterService().getMember(profile.getWorker());
        if (member == null) {
            return CompletableFuture.completedFuture(null);
        }
        UUID worker = member.getUuid();
        if (processReleases != null
                && jobId == profile.getOwnerJobID()
                && SlotRequestId.fromAllocation(profile.getSequence()) != null
                && SlotProfile.issuedBy(profile.getSequence(), worker)) {
            return releaseProcessSlot(worker, profile, false);
        }
        return this.<WorkerProfile>sendToMember(
                        new ReleaseSlotOperation(jobId, profile), profile.getWorker())
                .thenAccept(this::heartbeat);
    }

    private CompletableFuture<Void> releaseProcessSlot(
            UUID worker, SlotProfile slot, boolean recorded) {
        return processReleases.release(
                worker,
                slot,
                recorded,
                () -> {
                    Member live = nodeEngine.getClusterService().getMember(slot.getWorker());
                    if (live == null || !worker.equals(live.getUuid())) {
                        // That incarnation no longer has any slots.
                        return CompletableFuture.completedFuture(null);
                    }
                    if (!isRunning || !addressOfCurrentMasterIsLocal()) {
                        throw new IllegalStateException("Resource manager is no longer active");
                    }
                    return this.<WorkerProfile>sendToMember(
                                    new ReleaseSlotOperation(slot.getOwnerJobID(), slot),
                                    slot.getWorker())
                            .thenAccept(this::heartbeat);
                });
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

    /**
     * Worker assignments are serialized, but their callbacks may arrive in reverse order. Compare
     * and publish in one map operation so a delayed reply cannot reopen occupied slots. Slot
     * replies do not carry the periodic system load sample.
     */
    void acceptSlotReply(WorkerProfile snapshot, SlotProfile allocation) {
        if (allocation == null || snapshot.isDynamicSlot()) {
            heartbeat(snapshot);
            return;
        }
        WorkerProfile published =
                registerWorker.computeIfPresent(
                        snapshot.getAddress(),
                        (address, current) -> {
                            if (!acceptsSnapshot(snapshot)) {
                                return current;
                            }
                            if (snapshot.hasSnapshotIdentity()) {
                                // A retried request can return the same allocation with a newer
                                // snapshot.
                                return current.isNewerSnapshotThan(snapshot) ? current : snapshot;
                            }
                            // A legacy worker mints a unique token for each assignment. A larger
                            // snapshot already containing this exact token cannot predate its
                            // grant.
                            return current.getAssignedSlots().length
                                                    > snapshot.getAssignedSlots().length
                                            && Arrays.asList(current.getAssignedSlots())
                                                    .contains(allocation)
                                    ? current
                                    : snapshot;
                        });
        if (published == null) {
            heartbeat(snapshot);
        }
    }

    @Override
    public void onWorkerHeartbeat(WorkerProfile workerProfile) {
        heartbeat(workerProfile);
        UUID worker = processWorker(workerProfile);
        if (processReleases != null && worker != null) {
            processReleases.recover(
                    worker,
                    slot ->
                            releaseProcessSlot(worker, slot, true)
                                    .whenComplete(
                                            (unused, error) ->
                                                    logProcessSlotReleaseFailure(slot, error)));
        }
    }

    @Override
    public Set<String> previousProcessGrants(WorkerProfile profile, LongPredicate recovered) {
        UUID member = processWorker(profile);
        return member == null
                ? Collections.emptySet()
                : processSlots.previousGrants(profile, member, recovered);
    }

    @Override
    public void heartbeat(WorkerProfile workerProfile) {
        Address address = workerProfile.getAddress();
        if (!registerWorker.containsKey(address)) {
            if (!acceptsSnapshot(workerProfile)) {
                return;
            }
            // After takeover a process Worker can already hold confirmed grants. Reconcile them
            // by sequence instead of resetting every job on that member.
            if (!workerProfile.supportsProcessAdmission()) {
                sendToMember(new ResetResourceOperation(), address).join();
            }
        }
        publishWorkerProfile(workerProfile);
        UUID member = processWorker(workerProfile);
        if (member != null) {
            for (SlotProfile slot : processSlots.claimOrphans(workerProfile, member)) {
                try {
                    releaseResource(slot.getOwnerJobID(), slot)
                            .whenComplete((unused, error) -> finishOrphanRelease(slot, error));
                } catch (RuntimeException error) {
                    finishOrphanRelease(slot, error);
                }
            }
        }
    }

    private UUID processWorker(WorkerProfile profile) {
        if (!profile.supportsProcessAdmission()
                || profile.getAssignedSlots() == null
                || registerWorker.get(profile.getAddress()) != profile
                || !isRunning
                || nodeEngine == null
                || !addressOfCurrentMasterIsLocal()) {
            return null;
        }
        Member member = nodeEngine.getClusterService().getMember(profile.getAddress());
        return member != null && profile.isSnapshotOf(member.getUuid()) ? member.getUuid() : null;
    }

    private boolean addressOfCurrentMasterIsLocal() {
        return nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress());
    }

    private void finishOrphanRelease(SlotProfile slot, Throwable error) {
        processSlots.releaseFinished(slot);
        logProcessSlotReleaseFailure(slot, error);
    }

    private void logProcessSlotReleaseFailure(SlotProfile slot, Throwable error) {
        if (error != null) {
            log.warn(
                    "Could not reclaim process slot {} on {}",
                    slot.getSequence(),
                    slot.getWorker(),
                    error);
        }
    }

    /**
     * Check membership inside the address update, including after a blocking registration RPC.
     * Sequence numbers order only snapshots from the same live member.
     */
    private void publishWorkerProfile(WorkerProfile snapshot) {
        AtomicBoolean registered = new AtomicBoolean(false);
        AtomicBoolean updated = new AtomicBoolean(false);
        registerWorker.compute(
                snapshot.getAddress(),
                (address, current) -> {
                    if (!acceptsSnapshot(snapshot)
                            || (current != null && current.isNewerSnapshotThan(snapshot))) {
                        return current;
                    }
                    // Apply load and capacity from the same accepted member snapshot.
                    updateWorkerLoad(snapshot);
                    if (current == null) {
                        registered.set(true);
                        return snapshot;
                    }
                    updated.set(true);
                    return snapshot;
                });
        if (registered.get()) {
            onWorkerRegistered(snapshot.getAddress());
        } else if (updated.get()) {
            log.debug("received worker heartbeat from: {}", snapshot.getAddress());
        }
    }

    void onWorkerRegistered(Address address) {
        log.info("received new worker register: {}", address);
    }

    /** A replacement Worker at the same address starts its own snapshot sequence. */
    boolean acceptsSnapshot(WorkerProfile snapshot) {
        if (nodeEngine == null) {
            return true;
        }
        WorkerProfile current = registerWorker.get(snapshot.getAddress());
        if (!snapshot.hasSnapshotIdentity()
                && (current == null || !current.hasSnapshotIdentity())) {
            return !snapshot.supportsProcessAdmission();
        }
        Member live = nodeEngine.getClusterService().getMember(snapshot.getAddress());
        if (live == null) {
            return false;
        }
        return snapshot.hasSnapshotIdentity()
                ? snapshot.isSnapshotOf(live.getUuid())
                : !snapshot.supportsProcessAdmission() && !current.isSnapshotOf(live.getUuid());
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

    /** A live view keeps retries and refresh sweeps on the same registry as slot replies. */
    private Map<Address, WorkerProfile> filterWorkerByTag(Map<String, String> tagFilter) {
        if (tagFilter == null || tagFilter.isEmpty()) {
            return registerWorker;
        }
        return Maps.filterValues(
                registerWorker,
                worker ->
                        worker.getAttributes() != null
                                && worker.getAttributes()
                                        .entrySet()
                                        .containsAll(tagFilter.entrySet()));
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
