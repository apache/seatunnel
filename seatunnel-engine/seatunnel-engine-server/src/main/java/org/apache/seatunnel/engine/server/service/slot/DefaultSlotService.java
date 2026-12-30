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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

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
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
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
    private static final int DEFAULT_MAX_CLEANUP_RETRIES = 3;
    private static final long DEFAULT_CLEANUP_RETRY_BASE_DELAY_MS = 100L;
    private static final long MAX_CLEANUP_RETRY_DELAY_MS = 1000L;
    private final NodeEngineImpl nodeEngine;

    private AtomicReference<ResourceProfile> unassignedResource;

    private AtomicReference<ResourceProfile> assignedResource;

    private ConcurrentMap<Integer, SlotProfile> assignedSlots;

    private ConcurrentMap<Integer, SlotProfile> unassignedSlots;
    private ConcurrentMap<Integer, ReleasingSlot> releasingSlots;
    private ScheduledExecutorService scheduledExecutorService;
    private ScheduledExecutorService cleanupRetryExecutor;
    private final SlotServiceConfig config;
    private volatile boolean initStatus;
    private volatile boolean draining;
    private volatile String drainReason;
    private final int maxCleanupRetries;
    private final long cleanupRetryBaseDelayMs;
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
        this(
                nodeEngine,
                taskExecutionService,
                config,
                DEFAULT_MAX_CLEANUP_RETRIES,
                DEFAULT_CLEANUP_RETRY_BASE_DELAY_MS);
    }

    @VisibleForTesting
    public DefaultSlotService(
            NodeEngineImpl nodeEngine,
            TaskExecutionService taskExecutionService,
            SlotServiceConfig config,
            int maxCleanupRetries,
            long cleanupRetryBaseDelayMs) {
        this.nodeEngine = nodeEngine;
        this.config = config;
        this.taskExecutionService = taskExecutionService;
        this.maxCleanupRetries = Math.max(0, maxCleanupRetries);
        this.cleanupRetryBaseDelayMs = Math.max(0L, cleanupRetryBaseDelayMs);
        this.idGenerator = new IdGenerator();
    }

    @Override
    public void init() {
        initStatus = true;
        draining = false;
        drainReason = null;
        slotServiceSequence = UUID.randomUUID().toString();
        contexts = new ConcurrentHashMap<>();
        assignedSlots = new ConcurrentHashMap<>();
        unassignedSlots = new ConcurrentHashMap<>();
        releasingSlots = new ConcurrentHashMap<>();
        unassignedResource = new AtomicReference<>(new ResourceProfile());
        assignedResource = new AtomicReference<>(new ResourceProfile());
        // Dedicated daemon executor keeps cleanup retries independent of heartbeat RPCs.
        cleanupRetryExecutor =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread thread =
                                    new Thread(
                                            r,
                                            String.format(
                                                    "hz.%s.seaTunnel.slotCleanupRetry.thread",
                                                    nodeEngine.getHazelcastInstance().getName()));
                            thread.setDaemon(true);
                            return thread;
                        });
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
        synchronized (this) {
            if (draining) {
                LOGGER.warning(
                        String.format(
                                "ignoring slot service reset while worker is in %s state"
                                        + " (%d unresolved failed slot cleanup(s)): %s",
                                SlotReleaseState.WORKER_DRAINING,
                                countFailedReleasesLocked(),
                                drainReason));
                return;
            }
            // Reset cannot discard the only reference to an allocation's cleanup result,
            // including the interval between removing its context and finishing cleanup.
            if (!releasingSlots.isEmpty() || !contexts.isEmpty() || !assignedSlots.isEmpty()) {
                LOGGER.warning(
                        "Ignoring slot reset while allocations or their cleanups are active");
                return;
            }
            if (!initStatus) {
                this.close();
                init();
            }
        }
    }

    @Override
    public synchronized SlotAndWorkerProfile requestSlot(
            long jobId, ResourceProfile resourceProfile) {
        initStatus = false;
        if (draining) {
            LOGGER.warning(
                    String.format(
                            "rejecting slot request while worker is in %s state, jobID: %d,"
                                    + " reason: %s",
                            SlotReleaseState.WORKER_DRAINING, jobId, drainReason));
            return new SlotAndWorkerProfile(getWorkerProfile(), null);
        }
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
                            releasedContext == null
                                    ? CompletableFuture.completedFuture(null)
                                    : releasedContext.cleanupCompletion(),
                            releasingSlots);
            releasingSlots.put(releasedSlotId, releasingSlot);
        }
        // Cancel only task groups bound to this exact allocation outside the slot-service monitor
        // so lock ordering with TaskExecutionService cannot invert.
        executeCleanupAttempt(releasingSlot, 0);
    }

    private void executeCleanupAttempt(ReleasingSlot releasing, int attempt) {
        synchronized (this) {
            if (!isCurrentReleasingLocked(releasing)
                    || releasing.state == SlotReleaseState.RELEASED
                    || releasing.state == SlotReleaseState.WORKER_DRAINING
                    || releasing.retryCount != attempt
                    || releasing.attemptInFlight) {
                return;
            }
            releasing.state = SlotReleaseState.CLEANUP_IN_PROGRESS;
            releasing.attemptInFlight = true;
        }
        CompletableFuture<Void> cleanupFuture = releasing.allocationCleanup;
        try {
            // Cancellation scans live deployments. An already finished task can have left
            // that index before the release RPC arrives, so also await its allocation.
            if (taskExecutionService != null) {
                CompletableFuture<Void> cancellation =
                        taskExecutionService.cancelTaskGroupsForSlotAsync(
                                releasing.jobId, releasing.slotId, releasing.sequence);
                if (cancellation != null) {
                    cleanupFuture = CompletableFuture.allOf(cleanupFuture, cancellation);
                }
            }
        } catch (Throwable t) {
            handleSlotReleaseFailure(releasing, t, attempt);
            return;
        }
        cleanupFuture.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        handleSlotReleaseFailure(releasing, failure, attempt);
                    } else {
                        completeSlotRelease(releasing);
                    }
                });
    }

    private void completeSlotRelease(ReleasingSlot releasing) {
        synchronized (this) {
            // Guard against reset(), duplicate callbacks, and delayed callbacks from an earlier
            // allocation that previously used the same slot ID.
            if (!isCurrentReleasingLocked(releasing)
                    || releasing.state == SlotReleaseState.RELEASED
                    || releasing.state == SlotReleaseState.WORKER_DRAINING
                    || !releasing.tryFinalize()) {
                return;
            }
            this.releasingSlots.remove(releasing.slotId, releasing);
            releasing.state = SlotReleaseState.RELEASED;
            releasing.attemptInFlight = false;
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
                                    + " sequence: %s, retryCount: %d, state: %s",
                            releasing.jobId,
                            releasing.slotId,
                            releasing.sequence,
                            releasing.retryCount,
                            releasing.state));
        }
    }

    private void handleSlotReleaseFailure(ReleasingSlot releasing, Throwable failure, int attempt) {
        boolean scheduleRetry = false;
        int nextAttempt = 0;
        long delayMillis = 0L;
        ScheduledExecutorService retryExecutor = null;
        Throwable rootFailure = null;
        synchronized (this) {
            if (!isCurrentReleasingLocked(releasing)
                    || releasing.state == SlotReleaseState.RELEASED
                    || releasing.state == SlotReleaseState.WORKER_DRAINING
                    || releasing.retryCount != attempt) {
                return;
            }
            releasing.attemptInFlight = false;
            releasing.recordFailure(failure);
            rootFailure = releasing.firstFailure;
            boolean nonRetryable =
                    isNonRetryableCleanupFailure(failure)
                            || isNonRetryableCleanupFailure(releasing.firstFailure);
            if (!nonRetryable && releasing.retryCount < maxCleanupRetries) {
                releasing.retryCount++;
                nextAttempt = releasing.retryCount;
                releasing.state = SlotReleaseState.CLEANUP_RETRY_PENDING;
                delayMillis = computeRetryDelayMillis(nextAttempt);
                retryExecutor = this.cleanupRetryExecutor;
                if (retryExecutor != null && !retryExecutor.isShutdown()) {
                    scheduleRetry = true;
                } else {
                    transitionToDrainingLocked(releasing, "cleanup retry executor is unavailable");
                }
            } else {
                String reason =
                        nonRetryable
                                ? "non-retryable task cleanup failure"
                                : "cleanup retry limit exhausted (" + maxCleanupRetries + ")";
                transitionToDrainingLocked(releasing, reason);
            }
        }
        // Schedule retries outside the slot-service monitor so execution or rejection cannot
        // invert lock ordering or block concurrent slot operations.
        if (scheduleRetry) {
            LOGGER.warning(
                    String.format(
                            "slot release cleanup attempt failed; scheduling bounded retry,"
                                    + " jobID: %d, slotId: %d, sequence: %s, retryCount: %d/%d,"
                                    + " delayMs: %d, state: %s",
                            releasing.jobId,
                            releasing.slotId,
                            releasing.sequence,
                            nextAttempt,
                            maxCleanupRetries,
                            delayMillis,
                            SlotReleaseState.CLEANUP_RETRY_PENDING),
                    rootFailure);
            int scheduledAttempt = nextAttempt;
            try {
                retryExecutor.schedule(
                        () -> executeCleanupAttempt(releasing, scheduledAttempt),
                        delayMillis,
                        TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException rejected) {
                synchronized (this) {
                    if (isCurrentReleasingLocked(releasing)
                            && releasing.state != SlotReleaseState.RELEASED
                            && releasing.state != SlotReleaseState.WORKER_DRAINING) {
                        releasing.recordFailure(rejected);
                        transitionToDrainingLocked(releasing, "cleanup retry scheduling rejected");
                    }
                }
            }
        }
    }

    private void transitionToDrainingLocked(ReleasingSlot releasing, String reason) {
        if (!releasing.tryFinalize()) {
            return;
        }
        releasing.state = SlotReleaseState.WORKER_DRAINING;
        releasing.drainReason = reason;
        this.draining = true;
        this.drainReason =
                String.format(
                        "slot cleanup failed for jobID=%d, slotId=%d, sequence=%s (%s)",
                        releasing.jobId, releasing.slotId, releasing.sequence, reason);
        LOGGER.severe(
                String.format(
                        "slot release cleanup failed; transitioning worker to %s and keeping"
                                + " capacity unavailable, jobID: %d, slotId: %d, sequence: %s,"
                                + " retryCount: %d, state: %s, reason: %s",
                        SlotReleaseState.WORKER_DRAINING,
                        releasing.jobId,
                        releasing.slotId,
                        releasing.sequence,
                        releasing.retryCount,
                        releasing.state,
                        reason),
                releasing.firstFailure);
    }

    private boolean isCurrentReleasingLocked(ReleasingSlot releasing) {
        return this.releasingSlots == releasing.ownerReleasingSlots
                && this.releasingSlots.get(releasing.slotId) == releasing;
    }

    private int countFailedReleasesLocked() {
        int count = 0;
        for (ReleasingSlot releasing : releasingSlots.values()) {
            if (releasing.state == SlotReleaseState.WORKER_DRAINING) {
                count++;
            }
        }
        return count;
    }

    private long computeRetryDelayMillis(int retryAttempt) {
        if (cleanupRetryBaseDelayMs == 0L) {
            return 0L;
        }
        int shift = Math.min(Math.max(retryAttempt - 1, 0), 10);
        return Math.min(MAX_CLEANUP_RETRY_DELAY_MS, cleanupRetryBaseDelayMs * (1L << shift));
    }

    private static Throwable unwrapCompletionException(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static boolean isNonRetryableCleanupFailure(Throwable failure) {
        if (failure == null) {
            return false;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        return containsNonRetryableFailure(failure, visited);
    }

    private static boolean containsNonRetryableFailure(Throwable failure, Set<Throwable> visited) {
        if (failure == null || !visited.add(failure)) {
            return false;
        }
        if (failure instanceof TaskExecutionService.NonRetryableCleanupException) {
            return true;
        }
        if (containsNonRetryableFailure(failure.getCause(), visited)) {
            return true;
        }
        for (Throwable suppressed : failure.getSuppressed()) {
            if (containsNonRetryableFailure(suppressed, visited)) {
                return true;
            }
        }
        return false;
    }

    /** Returns whether this worker has entered draining state due to unresolved slot cleanup. */
    public synchronized boolean isDraining() {
        return draining;
    }

    /** Returns the reason this worker transitioned into draining state, or {@code null}. */
    public synchronized String getDrainReason() {
        return drainReason;
    }

    /** Returns immutable snapshots of all slot releases that transitioned the worker to drain. */
    public synchronized List<FailedSlotRelease> getFailedSlotReleases() {
        if (releasingSlots == null || releasingSlots.isEmpty()) {
            return Collections.emptyList();
        }
        List<FailedSlotRelease> failed = new ArrayList<>();
        for (ReleasingSlot releasing : releasingSlots.values()) {
            if (releasing.state == SlotReleaseState.WORKER_DRAINING) {
                failed.add(
                        new FailedSlotRelease(
                                releasing.jobId,
                                releasing.slotId,
                                releasing.sequence,
                                releasing.retryCount,
                                releasing.state,
                                releasing.drainReason,
                                releasing.firstFailure));
            }
        }
        return Collections.unmodifiableList(failed);
    }

    /** Returns the current release lifecycle state for the exact allocation, if tracked. */
    public synchronized Optional<SlotReleaseState> getReleaseState(
            long jobId, SlotProfile profile) {
        if (profile == null || releasingSlots == null) {
            return Optional.empty();
        }
        ReleasingSlot releasing = releasingSlots.get(profile.getSlotID());
        if (releasing != null
                && releasing.jobId == jobId
                && Objects.equals(releasing.sequence, profile.getSequence())) {
            return Optional.of(releasing.state);
        }
        return Optional.empty();
    }

    /** Lifecycle states for a released slot allocation awaiting task cleanup. */
    public enum SlotReleaseState {
        RELEASE_PENDING,
        CLEANUP_IN_PROGRESS,
        CLEANUP_RETRY_PENDING,
        RELEASED,
        WORKER_DRAINING
    }

    /** Observable snapshot of a slot release whose cleanup failed permanently. */
    public static final class FailedSlotRelease {
        private final long jobId;
        private final int slotId;
        private final String sequence;
        private final int retryCount;
        private final SlotReleaseState state;
        private final String reason;
        private final Throwable rootFailure;

        private FailedSlotRelease(
                long jobId,
                int slotId,
                String sequence,
                int retryCount,
                SlotReleaseState state,
                String reason,
                Throwable rootFailure) {
            this.jobId = jobId;
            this.slotId = slotId;
            this.sequence = sequence;
            this.retryCount = retryCount;
            this.state = state;
            this.reason = reason;
            this.rootFailure = rootFailure;
        }

        public long getJobId() {
            return jobId;
        }

        public int getSlotId() {
            return slotId;
        }

        public String getSequence() {
            return sequence;
        }

        public int getRetryCount() {
            return retryCount;
        }

        public SlotReleaseState getState() {
            return state;
        }

        public String getReason() {
            return reason;
        }

        public Throwable getRootFailure() {
            return rootFailure;
        }
    }

    private static final class ReleasingSlot {
        private final long jobId;
        private final int slotId;
        private final String sequence;
        private final SlotProfile slotProfile;
        private final CompletableFuture<Void> allocationCleanup;
        private final ConcurrentMap<Integer, ReleasingSlot> ownerReleasingSlots;
        private final AtomicBoolean finalized = new AtomicBoolean(false);
        private SlotReleaseState state = SlotReleaseState.RELEASE_PENDING;
        private boolean attemptInFlight;
        private int retryCount;
        private Throwable firstFailure;
        private String drainReason;

        private ReleasingSlot(
                long jobId,
                int slotId,
                String sequence,
                SlotProfile slotProfile,
                CompletableFuture<Void> allocationCleanup,
                ConcurrentMap<Integer, ReleasingSlot> ownerReleasingSlots) {
            this.jobId = jobId;
            this.slotId = slotId;
            this.sequence = sequence;
            this.slotProfile = slotProfile;
            this.allocationCleanup = allocationCleanup;
            this.ownerReleasingSlots = ownerReleasingSlots;
        }

        private boolean tryFinalize() {
            return finalized.compareAndSet(false, true);
        }

        private void recordFailure(Throwable failure) {
            if (failure == null) {
                return;
            }
            Throwable unwrapped = unwrapCompletionException(failure);
            if (firstFailure == null) {
                firstFailure = unwrapped;
            } else if (firstFailure != unwrapped) {
                firstFailure.addSuppressed(unwrapped);
            }
        }
    }

    private SlotProfile requireAssignedSlot(long expectedJobId, SlotProfile profile) {
        if (profile == null) {
            throw new WrongTargetSlotException("Slot profile must not be null");
        }
        SlotProfile assignedSlot = assignedSlots.get(profile.getSlotID());
        if (assignedSlot == null) {
            ReleasingSlot releasing = releasingSlots.get(profile.getSlotID());
            if (releasing != null
                    && releasing.jobId == expectedJobId
                    && Objects.equals(releasing.sequence, profile.getSequence())) {
                throw new WrongTargetSlotException(
                        String.format(
                                "Slot is already releasing (state=%s, retryCount=%d), slot"
                                        + " profile: %s",
                                releasing.state, releasing.retryCount, profile));
            }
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
        if (cleanupRetryExecutor != null) {
            cleanupRetryExecutor.shutdownNow();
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
        if (draining) {
            // Stop advertising usable capacity while unresolved failed slot cleanup remains.
            workerProfile.setUnassignedSlots(new SlotProfile[0]);
            workerProfile.setUnassignedResource(new ResourceProfile());
        } else {
            workerProfile.setUnassignedSlots(unassignedSlots.values().toArray(new SlotProfile[0]));
            workerProfile.setUnassignedResource(unassignedResource.get());
        }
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
