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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.error.StateStoreErrorHandlerCounter;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.properties.ClusterProperty;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Manages at most one live child JVM per job on this worker. Only this parent side owns a Hazelcast
 * {@link NodeEngineImpl}.
 *
 * <p>Locking and capacity invariants (all guarded by {@code synchronized (this)}):
 *
 * <ul>
 *   <li>A job ID appears in at most one of {@link #starting} or {@link #children}. Capacity
 *       includes distinct jobs with granted slots, pending launches and children awaiting cleanup.
 *   <li>Blocking launch work (cgroup preparation, OS process start, pipe bootstrap, settings write,
 *       and launch-failure cleanup) always runs outside {@code synchronized (this)} so slow startup
 *       of one job never stalls lease renewals of unrelated jobs.
 *   <li>{@link Child#groups} tracks actively executing or deploying task groups; {@link
 *       Child#retained} tracks {@code FINISHED} task groups kept reachable for late checkpoint
 *       callbacks until {@link #clean(TaskGroupLocation)} arrives or lease ownership is revoked.
 *   <li>{@link #retainedMetrics} keeps the last reported worker-side counters per {@link
 *       TaskGroupLocation} across JVM exit until {@link #clean(TaskGroupLocation)} or replacement
 *       deployment clears them, bounded to {@link #MAX_RETAINED_METRIC_GROUPS}.
 * </ul>
 */
@Slf4j
public final class JobProcessManager implements AutoCloseable {
    /**
     * Fallback cap on worker-retained final metrics snapshots if a master crashes before sending
     * {@code CleanTaskGroupContextOperation}.
     */
    private static final int MAX_RETAINED_METRIC_GROUPS = 4096;

    // Allow only the exact operations used by the task runtime. Check the destination
    // from the deserialized operation, never from tracing metadata supplied by the child.
    static boolean permitsMasterOperation(Operation op, long jobId) {
        Class<?> type = op.getClass();
        if (type == TaskAcknowledgeOperation.class) {
            return ((TaskAcknowledgeOperation) op).getTaskLocation().getJobId() == jobId;
        }
        if (type == TaskReportStatusOperation.class) {
            return ((TaskReportStatusOperation) op).getLocation().getJobId() == jobId;
        }
        if (type == CheckpointErrorReportOperation.class) {
            return ((CheckpointErrorReportOperation) op).getTaskLocation().getJobId() == jobId;
        }
        if (type == TriggerSchemaChangeAfterCheckpointOperation.class) {
            return ((TriggerSchemaChangeAfterCheckpointOperation) op).getTaskLocation().getJobId()
                    == jobId;
        }
        if (type == TriggerSchemaChangeBeforeCheckpointOperation.class) {
            return ((TriggerSchemaChangeBeforeCheckpointOperation) op).getTaskLocation().getJobId()
                    == jobId;
        }
        if (type == GetTaskGroupAddressOperation.class) {
            return ((GetTaskGroupAddressOperation) op).targetsMasterJob(jobId);
        }
        if (type == CloseIdleReaderOperation.class) {
            return ((CloseIdleReaderOperation) op).targetsMasterJob(jobId);
        }
        return type == LastCheckpointNotifyOperation.class
                && ((LastCheckpointNotifyOperation) op).targetsMasterJob(jobId);
    }

    @FunctionalInterface
    interface LaunchHook {
        void beforeLaunch(long jobId) throws IOException;
    }

    /** Guarded by {@code this}: published live/draining children keyed by job ID. */
    private final Map<Long, Child> children = new HashMap<>();
    // A failed rmdir must keep the reservation, but an empty leaf cannot run a task.
    private final Map<Long, Path> failedCleanup = new HashMap<>();
    /** Guarded by {@code this}: two-phase startup reservations keyed by job ID. */
    private final Map<Long, StartingChild> starting = new HashMap<>();
    /**
     * Guarded by {@code this}: final/latest worker-side metric snapshots retained across child exit
     * until {@link #clean(TaskGroupLocation)} or a replacement deployment at the same location.
     */
    private final Map<TaskGroupLocation, RetainedMetrics> retainedMetrics = new LinkedHashMap<>();

    // A slot can outlive its process or be released before the last checkpoint callback.
    // Count the union of these claims, starting children and live generations exactly once.
    private final Map<Long, Set<String>> claims = new HashMap<>();
    private final WorkerLoadProtection protection;
    // Job lease replies must remain ahead of their deadline even during a launch burst.
    private volatile long slowLeaseAt;
    private long rejectedSlots;
    private long snapshotSequence;
    private final int capacity;
    private final TaskExecutionService owner;
    private final NodeEngineImpl node;
    private final EngineStateStores stores;
    private final EngineConfig config;
    private final Executor executor;
    private final JobProcessCgroup limits;
    private final JobProcessOwnershipBatcher ownershipBatcher;
    // A slow ownership check can block writes but must not consume the entire recovery window.
    private final long leaseMillis;
    // Passed to JobProcessMain. Even a frozen worker cannot keep a child alive past this
    // interval without a confirmed renewal. Never exceed half the membership timeout.
    private final long haltMillis;
    private final LaunchHook launchHook;
    /** Guarded by {@code this}: set on {@link #close()} to block new deployments and launches. */
    private boolean stopped;

    JobProcessManager(
            TaskExecutionService owner,
            EngineConfig config,
            EngineStateStores stores,
            Executor executor,
            JobProcessCgroup limits) {
        this(owner, config, stores, executor, limits, jobId -> {});
    }

    JobProcessManager(
            TaskExecutionService owner,
            EngineConfig config,
            EngineStateStores stores,
            Executor executor,
            JobProcessCgroup limits,
            LaunchHook launchHook) {
        this.limits = limits;
        this.capacity = WorkerLoadProtection.capacity(config);
        this.protection = new WorkerLoadProtection(config, this);
        this.owner = owner;
        this.node = owner.getNodeEngine();
        this.stores = stores;
        this.config = config;
        this.executor = executor;
        this.launchHook = launchHook == null ? jobId -> {} : launchHook;
        haltMillis =
                Math.min(
                        15_000L,
                        node.getProperties().getMillis(ClusterProperty.MAX_NO_HEARTBEAT_SECONDS)
                                / 2);
        leaseMillis = JobProcessLease.writeMillis(haltMillis);
        // Pass the underlying Hazelcast InvocationFuture directly (no wrapper orTimeout) so the
        // batcher keeps inFlight held until the physical transport RPC actually completes.
        this.ownershipBatcher =
                new JobProcessOwnershipBatcher(
                        groups ->
                                NodeEngineUtil.sendOperationToMasterNode(
                                        node, new CheckTaskGroupOwnershipOperation(groups)),
                        Math.max(1000L, leaseMillis));
    }

    /** Sample outside the registry monitor. Never perform filesystem IO on the renewal path. */
    public void sampleLoad() {
        if (limits != null) {
            limits.checkPriorGenerations();
            retryCleanup();
        }
        if (!config.isWorkerLoadEnabled()) {
            return;
        }
        protection.sample(liveLeaves(), WorkerLoadProtection.Trigger.HEARTBEAT);
    }

    /** Use the same CPU and memory pressure for scheduling and local admission. */
    public SystemLoadInfo sampledLoad() {
        return protection.systemLoad();
    }

    private void retryCleanup() {
        Map<Long, Path> pending;
        synchronized (this) {
            pending = Map.copyOf(failedCleanup);
        }
        pending.forEach(
                (jobId, leaf) -> {
                    if (!JobProcessCgroup.isEmpty(leaf)) {
                        return;
                    }
                    Child child;
                    synchronized (this) {
                        child = children.get(jobId);
                    }
                    if (child != null && leaf.equals(child.leaf)) {
                        // Terminal reports may retry while the master is unavailable.
                        executor.execute(() -> exited(child));
                    }
                    try {
                        Files.deleteIfExists(leaf);
                        synchronized (this) {
                            failedCleanup.remove(jobId, leaf);
                        }
                    } catch (IOException busy) {
                        log.debug("Job cgroup is still busy: {}", leaf, busy);
                    }
                });
    }

    private Map<Long, Path> liveLeaves() {
        Map<Long, Path> leaves = new HashMap<>();
        synchronized (this) {
            children.forEach(
                    (id, child) -> {
                        if (child.leaf != null) {
                            leaves.put(id, child.leaf);
                        }
                    });
        }
        return leaves;
    }

    /**
     * Reserve once for all slots of a local job, including parallel requests between heartbeats.
     */
    public synchronized boolean reserve(long jobId, String sequence) {
        if (pressure() != null || refusal(jobId) != null) {
            rejectedSlots++;
            return false;
        }
        claims.computeIfAbsent(jobId, ignored -> new HashSet<>()).add(sequence);
        return true;
    }

    /** Release only the matching allocation. Process exit has an independent lifetime. */
    public synchronized void releaseSlot(long jobId, String sequence) {
        Set<String> slots = claims.get(jobId);
        if (slots != null && slots.remove(sequence) && slots.isEmpty()) {
            claims.remove(jobId);
        }
    }

    // Direct deployments have no slot. A released token must never authorize a later attempt.
    private boolean hasAllocation(long jobId, Deployment deployment) {
        return deployment.sequence == null
                || claims.getOrDefault(jobId, Set.of()).contains(deployment.sequence);
    }

    /** Advertise global pressure separately from lack of capacity for a new job JVM. */
    public synchronized void describe(WorkerProfile profile) {
        Set<Long> jobs = chargedJobs();
        String busy = pressure();
        Headroom room = new Headroom(jobs.size());
        String reason = busy == null ? room.refusal() : busy;
        Set<Long> reusable = new HashSet<>();
        if (busy == null) {
            for (Long id : jobs) {
                if (refusal(id) == null) {
                    reusable.add(id);
                }
            }
        }
        profile.setProcessCapacity(reason == null ? room.available() : 0, jobs, reusable, reason);
        profile.recordProcessUsage(
                jobs.size(),
                rejectedSlots,
                node.getLocalMember().getUuid().toString(),
                ++snapshotSequence,
                protection.sampleAgeMillis());
    }

    /**
     * Check latency locally as well as in the periodic host sample. Nothing in the control path
     * waits on this gate. A slow ownership lookup only pauses new work.
     */
    private String pressure() {
        if (stopped) {
            return "stopped";
        }
        if (!failedCleanup.isEmpty()) {
            return "job process cleanup failed";
        }
        if (limits != null && limits.hasPriorGenerations()) {
            return "prior job cgroups still populated";
        }
        if (config.isWorkerLoadEnabled()) {
            long slow = slowLeaseAt;
            if (slow != 0 && System.nanoTime() - slow < TimeUnit.SECONDS.toNanos(15)) {
                return "slow ownership renewal";
            }
            for (Child child : children.values()) {
                if (child.channel.underPressure()) {
                    return "IPC backlog";
                }
            }
        }
        return protection.busy();
    }

    private Set<Long> chargedJobs() {
        Set<Long> jobs = new HashSet<>(claims.keySet());
        jobs.addAll(children.keySet());
        jobs.addAll(starting.keySet());
        jobs.addAll(failedCleanup.keySet());
        return jobs;
    }

    private String refusal(long jobId) {
        int maximum = config.getJobProcessMaxSlots();
        Set<String> slots = claims.get(jobId);
        if (maximum > 0 && slots != null && slots.size() >= maximum) {
            return "job-process-max-slots";
        }
        Child child = children.get(jobId);
        if (child != null) {
            return child.draining || !child.process.isAlive() || protection.full(child.leaf)
                    ? "process unavailable"
                    : null;
        }
        StartingChild pending = starting.get(jobId);
        if (pending != null) {
            return pending.aborted ? "cleanup pending" : null;
        }
        return slots != null ? null : new Headroom(chargedJobs().size()).refusal();
    }

    /**
     * Compute the same capacity for the heartbeat, first slot grant and final pre-launch check. The
     * caller holds the registry lock. The OS sample is published under that lock.
     */
    private final class Headroom {
        private final int processes;
        private final int launches;
        private final long memory;

        Headroom(int charged) {
            int pending = charged;
            int unsampled = charged;
            long credit = 0;
            for (Child child : children.values()) {
                if (child.readyAt != 0) {
                    pending--;
                    if (protection.observed(child.readyAt)) {
                        unsampled--;
                    }
                }
                credit += protection.usage(child.leaf);
            }
            int starts = config.getJobProcessMaxConcurrentStarts();
            processes = capacity - charged;
            launches = starts == 0 ? Integer.MAX_VALUE : starts - pending;
            memory = protection.remaining(charged, unsampled, credit);
        }

        int available() {
            return (int) Math.max(0, Math.min(memory, Math.min(processes, launches)));
        }

        String refusal() {
            if (processes <= 0) {
                return "job-process-limit";
            }
            if (launches <= 0) {
                return "job-process-max-concurrent-starts";
            }
            return memory > 0 ? null : "insufficient memory";
        }
    }

    /**
     * Reserves a task group once per location using two-phase child startup. Duplicate deploys and
     * concurrent cancels observe the same {@link Deployment#result}. Blocking process creation and
     * cgroup preparation run outside {@code synchronized (this)} so unrelated jobs can renew their
     * leases unimpeded.
     */
    TaskDeployState deploy(TaskGroupImmutableInformation info) {
        return deploy(info, null);
    }

    /**
     * Local and remote slot deployments supply their allocation sequence. Direct callers without a
     * slot must still pass the same process limits.
     */
    TaskDeployState deploy(TaskGroupImmutableInformation info, String sequence) {
        TaskGroupLocation location = info.getTaskGroupLocation();
        long jobId = info.getJobId();
        Deployment deployment = new Deployment(info.getExecutionId(), sequence);
        Child child = null;
        StartingChild pending = null;
        boolean launcher = false;
        Deployment previous = null;

        synchronized (this) {
            if (stopped
                    || failedCleanup.containsKey(jobId)
                    || location.getJobId() != jobId
                    || !hasAllocation(jobId, deployment)) {
                return TaskDeployState.failed(
                        new IllegalStateException("Cannot deploy " + location));
            }
            child = children.get(jobId);
            if (child != null) {
                if (child.draining
                        || !child.process.isAlive()
                        || (child.groups.isEmpty() && child.retained.isEmpty())) {
                    return TaskDeployState.failed(
                            new IllegalStateException(
                                    "Previous process is exiting for " + location));
                }
                previous = child.groups.putIfAbsent(location, deployment);
                if (previous == null) {
                    child.retained.remove(location);
                    retainedMetrics.remove(location);
                }
            } else {
                pending = starting.get(jobId);
                if (pending != null) {
                    if (pending.aborted) {
                        return TaskDeployState.failed(
                                new IllegalStateException(
                                        "Previous process is exiting for " + location));
                    }
                    previous = pending.groups.putIfAbsent(location, deployment);
                    if (previous == null) {
                        retainedMetrics.remove(location);
                    }
                } else {
                    // Ordinary pressure is checked before assigning the first slot. Do not revoke
                    // an accepted allocation because a later heartbeat reports high CPU.
                    String reason = null;
                    if (!claims.containsKey(jobId)) {
                        reason = pressure();
                        if (reason == null) {
                            reason = refusal(jobId);
                        }
                    }
                    if (reason != null) {
                        return TaskDeployState.failed(
                                new IllegalStateException(
                                        "Worker " + reason + " reached for " + location));
                    }
                    pending = new StartingChild(jobId);
                    pending.groups.put(location, deployment);
                    starting.put(jobId, pending);
                    retainedMetrics.remove(location);
                    launcher = true;
                }
            }
        }

        if (previous != null) {
            // A retry at the same location can overlap cancellation of the old attempt.
            if (previous.executionId != deployment.executionId
                    || !Objects.equals(previous.sequence, sequence)) {
                return TaskDeployState.failed(
                        new IllegalStateException("Another deployment still owns " + location));
            }
            return previous.result.join();
        }
        if (child != null) {
            return deployReserved(child, location, deployment, info);
        }
        if (launcher) {
            return launchAndDeploy(pending, location, deployment, info);
        }
        return awaitLaunchAndDeploy(pending, location, deployment, info);
    }

    /**
     * Phase 2 for the thread that created {@code pending}: runs blocking launch outside {@code
     * synchronized (this)}, then publishes the child under lock only if neither stopped nor fully
     * canceled during launch.
     */
    private TaskDeployState launchAndDeploy(
            StartingChild pending,
            TaskGroupLocation location,
            Deployment deployment,
            TaskGroupImmutableInformation info) {
        long jobId = pending.jobId;
        Child launched;
        try {
            launchHook.beforeLaunch(jobId);
            launched = new Child(pending);
        } catch (IOException | RuntimeException error) {
            Map<TaskGroupLocation, Deployment> failedGroups;
            synchronized (this) {
                pending.aborted = true;
                failedGroups = new HashMap<>(pending.groups);
                pending.groups.clear();
            }
            releaseUnpublished(pending);
            TaskDeployState failed = TaskDeployState.failed(error);
            for (Map.Entry<TaskGroupLocation, Deployment> entry : failedGroups.entrySet()) {
                Deployment dep = entry.getValue();
                dep.result.complete(failed);
                if (dep.cancelRequested) {
                    TaskGroupLocation loc = entry.getKey();
                    executor.execute(
                            () ->
                                    owner.notifyTaskStatusToMaster(
                                            loc,
                                            new TaskExecutionState(
                                                    loc,
                                                    ExecutionState.CANCELED,
                                                    dep.executionId)));
                }
            }
            pending.ready.completeExceptionally(error);
            return failed;
        }

        boolean publish;
        boolean allCanceled;
        synchronized (this) {
            boolean abortAll = stopped || starting.get(jobId) != pending || pending.aborted;
            allCanceled =
                    !abortAll
                            && !pending.groups.isEmpty()
                            && pending.groups.values().stream().allMatch(d -> d.cancelRequested);
            publish = !abortAll && !allCanceled;
            if (publish) {
                launched.groups.putAll(pending.groups);
                starting.remove(jobId, pending);
                children.put(jobId, launched);
                launched.start();
            } else {
                // Keep pending in `starting` until unused process & cgroup cleanup finishes so
                // active() and worker capacity stay accurate while tearing down.
                pending.aborted = true;
            }
        }

        if (publish) {
            pending.ready.complete(launched);
            return deployReserved(launched, location, deployment, info);
        }

        launched.destroyUnused();
        releaseUnpublished(pending);
        Map<TaskGroupLocation, Deployment> canceledOrAborted;
        synchronized (this) {
            canceledOrAborted = new HashMap<>(pending.groups);
            pending.groups.clear();
        }
        if (allCanceled) {
            TaskDeployState accepted = TaskDeployState.success();
            for (Map.Entry<TaskGroupLocation, Deployment> entry : canceledOrAborted.entrySet()) {
                Deployment dep = entry.getValue();
                dep.result.complete(accepted);
                TaskGroupLocation loc = entry.getKey();
                executor.execute(
                        () ->
                                owner.notifyTaskStatusToMaster(
                                        loc,
                                        new TaskExecutionState(
                                                loc, ExecutionState.CANCELED, dep.executionId)));
            }
            pending.ready.complete(null);
            return accepted;
        }
        IOException stopError =
                new IOException("Job process manager stopped during launch for " + location);
        TaskDeployState failed = TaskDeployState.failed(stopError);
        for (Deployment dep : canceledOrAborted.values()) {
            dep.result.complete(failed);
        }
        pending.ready.completeExceptionally(stopError);
        return failed;
    }

    private void checkLaunchMemory(StartingChild pending) throws IOException {
        if (!config.isWorkerLoadEnabled()) {
            return;
        }
        // A sibling JVM can grow between the slot grant and fork. Refresh outside the registry
        // lock, without advancing the heartbeat or CPU/GC recovery counters.
        protection.sample(liveLeaves(), WorkerLoadProtection.Trigger.LAUNCH);
        synchronized (this) {
            // Slot grants still charge every claim. If memory shrank, commit only launches that
            // fit now, instead of letting unstarted claims prevent every JVM from starting.
            int committed = children.size();
            for (StartingChild other : starting.values()) {
                if (other.launchApproved) {
                    committed++;
                }
            }
            if (stopped
                    || pending.aborted
                    || starting.get(pending.jobId) != pending
                    || !failedCleanup.isEmpty()
                    || new Headroom(committed).memory <= 0) {
                throw new IOException(
                        "Unsafe worker load or insufficient memory for reserved job "
                                + pending.jobId);
            }
            pending.launchApproved = true;
        }
    }

    /**
     * An unpublished child can outlive forced termination. Keep its charge until both exit and
     * cgroup cleanup are confirmed, including bootstrap failures before channel creation.
     */
    private void releaseUnpublished(StartingChild pending) {
        pending.cleanup.whenComplete(
                (clean, failure) -> {
                    if (Boolean.TRUE.equals(clean)) {
                        synchronized (this) {
                            starting.remove(pending.jobId, pending);
                        }
                    } else {
                        if (pending.leaf != null) {
                            synchronized (this) {
                                failedCleanup.put(pending.jobId, pending.leaf);
                                starting.remove(pending.jobId, pending);
                            }
                        }
                        log.error(
                                "Unconfirmed launch cleanup for job {}. Retaining capacity",
                                pending.jobId,
                                failure);
                    }
                });
    }

    /** Joins an in-flight startup for a sibling group of the same job outside the manager lock. */
    private TaskDeployState awaitLaunchAndDeploy(
            StartingChild pending,
            TaskGroupLocation location,
            Deployment deployment,
            TaskGroupImmutableInformation info) {
        Child child;
        try {
            child = pending.ready.join();
        } catch (CompletionException error) {
            return deployment.result.join();
        }
        if (child == null) {
            return deployment.result.join();
        }
        return deployReserved(child, location, deployment, info);
    }

    /**
     * Completes a previously reserved {@link Deployment} on {@code child}.
     *
     * <p>Ownership and terminal-reporting contract:
     *
     * <ul>
     *   <li>This method is the sole completer of {@link Deployment#result} after publication.
     *   <li>Local JAR resolution and ownership verification execute outside {@code synchronized
     *       (this)} while the reservation remains visible to {@link #active} and {@link #cancel}.
     *   <li>{@code synchronized (this)} orders {@link Deployment#cancelRequested} against {@link
     *       Deployment#dispatched}: a cancel before dispatch skips IPC and reports {@code CANCELED}
     *       via {@link #release}; a cancel after dispatch waits on {@link Deployment#result}.
     *   <li>On synchronous IPC/dispatch failure, {@link Deployment#syncDeployFailed} is set under
     *       {@code synchronized (this)} so {@link #exited} suppresses a duplicate async {@code
     *       FAILED} callback for this deployment while still reporting accepted sibling groups.
     * </ul>
     */
    private TaskDeployState deployReserved(
            Child child,
            TaskGroupLocation location,
            Deployment deployment,
            TaskGroupImmutableInformation info) {
        // Resolve local paths only after publishing the reservation, outside the registry lock.
        // A repeated deploy must share both the lookup and the original execution ID.
        TaskGroupImmutableInformation local;
        try {
            local = resolveJars(info);
            if (!child.owns(location)) {
                throw new IllegalStateException("Worker no longer owns " + location);
            }
        } catch (RuntimeException e) {
            TaskDeployState failed = TaskDeployState.failed(e);
            release(child, location, deployment, null);
            deployment.result.complete(failed);
            return failed;
        }
        boolean released;
        synchronized (this) {
            if (stopped
                    || children.get(child.jobId) != child
                    || child.draining
                    || !child.process.isAlive()) {
                deployment.syncDeployFailed = true;
                TaskDeployState failed =
                        TaskDeployState.failed(
                                new IOException(
                                        "Job process stopped before dispatch for " + location));
                deployment.result.complete(failed);
                return failed;
            }
            released = !deployment.cancelRequested && !hasAllocation(child.jobId, deployment);
            deployment.dispatched = !deployment.cancelRequested && !released;
        }
        if (released) {
            TaskDeployState failed =
                    TaskDeployState.failed(
                            new IllegalStateException(
                                    "Slot released before dispatch for " + location));
            release(child, location, deployment, null);
            deployment.result.complete(failed);
            return failed;
        }
        if (!deployment.dispatched) {
            // Cancellation won before dispatch. Never start connector code just to cancel it.
            TaskDeployState accepted = TaskDeployState.success();
            deployment.result.complete(accepted);
            executor.execute(
                    () ->
                            release(
                                    child,
                                    location,
                                    deployment,
                                    new TaskExecutionState(
                                            location,
                                            ExecutionState.CANCELED,
                                            deployment.executionId)));
            return accepted;
        }
        TaskDeployState result;
        try {
            result = child.channel.<TaskDeployState>request("deploy", local).join();
            if (result.isSuccess()) {
                synchronized (this) {
                    if (child.readyAt == 0) {
                        child.readyAt = System.nanoTime();
                    }
                }
            }
        } catch (CompletionException e) {
            // Single terminal reporting path: mark this deployment as synchronously failed so
            // exited() does not also queue a duplicate async FAILED report that could hit a later
            // replacement attempt at the same TaskGroupLocation.
            synchronized (this) {
                deployment.syncDeployFailed = true;
            }
            // A lost reply does not prove that the child rejected the deployment. Keep the
            // reservation until the exit callback has fenced every writer in this generation.
            child.channel.close();
            // PhysicalVertex also initiates recovery on a synchronous deployment failure.
            // Wait for the same cleanup as exited(), never for its executor or a master RPC.
            try {
                // Allow the ten-second drain plus time for OS exit, without pinning a
                // deployment thread forever if the operating system cannot reap the JVM.
                if (!child.terminated.toCompletableFuture().get(15, TimeUnit.SECONDS)) {
                    e.addSuppressed(new IOException("Cannot confirm cleanup for " + location));
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                e.addSuppressed(interrupted);
            } catch (ExecutionException | TimeoutException cleanupError) {
                e.addSuppressed(cleanupError);
            }
            result = TaskDeployState.failed(e);
            deployment.result.complete(result);
            return result;
        }
        if (!result.isSuccess()) {
            release(child, location, deployment, null);
        }
        deployment.result.complete(result);
        return result;
    }

    private TaskGroupImmutableInformation resolveJars(TaskGroupImmutableInformation info) {
        List<Set<URL>> local = new ArrayList<>(info.getJars());
        for (int i = 0; i < info.getTasksData().size(); i++) {
            Set<ConnectorJarIdentifier> ids = info.getConnectorJarIdentifiers().get(i);
            if (ids != null && !ids.isEmpty()) {
                local.set(i, owner.getServerConnectorPackageClient().getConnectorJarFromLocal(ids));
            }
        }
        return new TaskGroupImmutableInformation(
                info.getJobId(),
                info.getExecutionId(),
                info.getTaskGroupType(),
                info.getTaskGroupLocation(),
                info.getTaskGroupName(),
                info.getTasksData(),
                local,
                info.getConnectorJarIdentifiers());
    }

    /**
     * Returns true while {@code location} is starting, actively executing, or waiting for final
     * OS-exit fencing after a non-FINISHED termination. Retained {@code FINISHED} groups return
     * false to match thread-mode {@code getActiveExecutionContext()} semantics.
     */
    synchronized boolean active(TaskGroupLocation location) {
        StartingChild pending = starting.get(location.getJobId());
        if (pending != null && pending.groups.containsKey(location)) {
            return true;
        }
        Child child = children.get(location.getJobId());
        return child != null
                && (child.groups.containsKey(location) || location.equals(child.lastGroup));
    }

    void invoke(TaskLocation target, TracingOperation operation) {
        Child child = lookup(target.getTaskGroupLocation());
        if (child == null) {
            throw new IllegalStateException("No process for " + target);
        }
        if (operation instanceof CheckpointFinishedOperation
                || operation instanceof CheckpointEndOperation) {
            try {
                child.checkpointCallbacks.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "Interrupted waiting to dispatch checkpoint callback for " + target, e);
            }
            try {
                child.channel
                        .request(
                                JobProcessChannel.CHECKPOINT_CALLBACK,
                                operation,
                                operation.getCallerAddress())
                        .join();
            } finally {
                child.checkpointCallbacks.release();
            }
            return;
        }
        child.channel.request("invoke", operation, operation.getCallerAddress()).join();
    }

    /** Never send a cancel ahead of a deploy, or redirect it to a replacement child. */
    void cancel(TaskGroupLocation location) {
        Child child;
        Deployment deployment;
        synchronized (this) {
            StartingChild pending = starting.get(location.getJobId());
            if (pending != null) {
                Deployment pendingDeployment = pending.groups.get(location);
                if (pendingDeployment != null) {
                    pendingDeployment.cancelRequested = true;
                }
                return;
            }
            child = lookup(location);
            deployment = child == null ? null : child.groups.get(location);
            if (deployment == null) {
                if (child != null && location.equals(child.lastGroup) && child.finalState == null) {
                    // Deployment was rejected, but the master saw an active group during cleanup.
                    child.finalState =
                            new TaskExecutionState(
                                    location, ExecutionState.CANCELED, child.lastExecutionId);
                }
                return;
            }
            if (deployment.cancelRequested) {
                return;
            }
            deployment.cancelRequested = true;
            if (!deployment.dispatched) {
                return;
            }
        }
        // Deployment may itself be waiting for a worker callback. Do not block the Hazelcast
        // operation thread while waiting for the acknowledgement.
        deployment.result.thenAccept(
                result -> {
                    synchronized (this) {
                        if (!result.isSuccess()
                                || lookup(location) != child
                                || child.groups.get(location) != deployment
                                || !child.process.isAlive()) {
                            return;
                        }
                    }
                    child.channel
                            .request("cancel", location, deployment.executionId)
                            .whenComplete(
                                    (ignored, error) -> {
                                        if (error != null) {
                                            // The master is now waiting for a terminal report.
                                            // Fence this generation if delivery is uncertain.
                                            child.channel.close();
                                        }
                                    });
                });
    }

    /**
     * Releases worker-retained final metrics and any retained {@code FINISHED} task group context.
     * Stops the child JVM once the last retained group is cleaned and no active groups remain.
     */
    void clean(TaskGroupLocation location) {
        Child child;
        boolean stopChild = false;
        synchronized (this) {
            retainedMetrics.remove(location);
            child = lookup(location);
            if (child == null || child.draining || child.groups.containsKey(location)) {
                return;
            }
            boolean removedRetained = child.retained.remove(location);
            if (removedRetained && child.groups.isEmpty() && child.retained.isEmpty()) {
                child.draining = true;
                stopChild = true;
            }
        }
        if (stopChild) {
            child.stop();
        } else {
            child.channel.request("clean", location).join();
        }
    }

    @Override
    public void close() {
        List<Child> remaining;
        synchronized (this) {
            stopped = true;
            starting.values().forEach(p -> p.aborted = true);
            // Keep ownership visible to concurrent probes until each exit is confirmed.
            remaining = new ArrayList<>(children.values());
        }
        remaining.forEach(Child::stop);
    }

    private synchronized Child lookup(TaskGroupLocation location) {
        return children.get(location.getJobId());
    }

    /**
     * Transitions one active {@link Deployment} out of {@link Child#groups}.
     *
     * <p>Terminal transition contract:
     *
     * <ul>
     *   <li>A {@code FINISHED} group moves into {@link Child#retained} and keeps the child JVM
     *       reachable for late checkpoint completion/end callbacks (for example, idle-closed CDC
     *       readers or master-takeover replay) until {@link #clean(TaskGroupLocation)} arrives or
     *       lease ownership is revoked.
     *   <li>A {@code FAILED}, {@code CANCELED}, or rejected deployment stops and fences the child
     *       before notifying the master whenever no active groups or other-pipeline retained groups
     *       remain.
     *   <li>A callback from an older process generation never mutates a replacement child.
     * </ul>
     */
    private void release(
            Child child,
            TaskGroupLocation group,
            Deployment deployment,
            TaskExecutionState terminal) {
        boolean stopChild = false;
        boolean rejected = terminal == null;
        synchronized (this) {
            if (stopped
                    || children.get(child.jobId) != child
                    || !child.groups.remove(group, deployment)) {
                return;
            }
            if (terminal == null && deployment.cancelRequested) {
                terminal =
                        new TaskExecutionState(
                                group, ExecutionState.CANCELED, deployment.executionId);
            } else if (terminal != null) {
                terminal = terminal.withExecutionId(deployment.executionId);
            }
            boolean retainFinished =
                    terminal != null && terminal.getExecutionState() == ExecutionState.FINISHED;
            if (retainFinished) {
                child.retained.add(group);
            } else if (child.groups.isEmpty()) {
                boolean otherPipelineRetained =
                        child.retained.stream()
                                .anyMatch(r -> r.getPipelineId() != group.getPipelineId());
                if (!otherPipelineRetained) {
                    // A bounded stop may time out or be interrupted. The exit callback owns the
                    // reservation and final notification even when stop returns before OS exit.
                    child.retained.clear();
                    child.draining = true;
                    child.lastGroup = group;
                    child.lastExecutionId = deployment.executionId;
                    child.finalState = terminal;
                    stopChild = true;
                }
            }
        }
        if (stopChild) {
            child.stop();
        } else if (terminal != null) {
            TaskExecutionState report = terminal;
            if (rejected) {
                // A synchronous deploy caller can still hold the master's vertex lock.
                executor.execute(() -> owner.notifyTaskStatusToMaster(group, report));
            } else {
                owner.notifyTaskStatusToMaster(group, report);
            }
        }
    }

    /**
     * Runs after OS exit and confirmed cgroup cleanup. Removes {@code child} from {@link
     * #children}, delivers {@link Child#finalState} if present, and asynchronously reports {@code
     * FAILED} (carrying each group's {@code executionId}) only for active deployments that did not
     * already return a synchronous deploy failure. Retained {@code FINISHED} groups are never
     * reported as failed.
     */
    private void exited(Child child) {
        List<Map.Entry<TaskGroupLocation, Deployment>> lost;
        TaskExecutionState finalState;
        synchronized (this) {
            if (!children.remove(child.jobId, child) || stopped) {
                return;
            }
            lost = new ArrayList<>();
            for (Map.Entry<TaskGroupLocation, Deployment> entry : child.groups.entrySet()) {
                if (!entry.getValue().syncDeployFailed) {
                    lost.add(entry);
                }
            }
            finalState = child.finalState;
        }
        child.channel.close();
        if (config.isWorkerLoadEnabled() && !lost.isEmpty()) {
            // A retry can arrive before the next heartbeat. Refresh the old JVM's memory
            // footprint off the exit path without advancing the CPU/GC recovery window.
            CompletableFuture.runAsync(
                    () -> protection.sample(liveLeaves(), WorkerLoadProtection.Trigger.EXIT));
        }
        if (finalState != null) {
            owner.notifyTaskStatusToMaster(finalState.getTaskGroupLocation(), finalState);
        }
        if (lost.isEmpty()) {
            return;
        }
        String reason =
                "Job "
                        + child.jobId
                        + " JVM "
                        + child.process.pid()
                        + " exited with code "
                        + child.process.exitValue();
        log.warn("{} with {} active groups", reason, lost.size());
        for (Map.Entry<TaskGroupLocation, Deployment> entry : lost) {
            TaskGroupLocation group = entry.getKey();
            long executionId = entry.getValue().executionId;
            executor.execute(
                    () ->
                            owner.notifyTaskStatusToMaster(
                                    group,
                                    new TaskExecutionState(
                                            group, ExecutionState.FAILED, reason, executionId)));
        }
    }

    /**
     * Records the child's latest reported counters per {@link TaskGroupLocation} under {@code
     * synchronized (this)} so final counters survive JVM exit until {@link
     * #clean(TaskGroupLocation)} or a replacement deployment clears them.
     */
    private void retainReportedMetrics(
            Child child,
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
            Map<TaskLocation, String> names) {
        Map<TaskGroupLocation, Map<TaskLocation, SeaTunnelMetricsContext>> byGroup =
                new HashMap<>();
        Map<TaskGroupLocation, Map<TaskLocation, String>> namesByGroup = new HashMap<>();
        for (Map.Entry<TaskLocation, SeaTunnelMetricsContext> entry : snapshot.entrySet()) {
            TaskLocation taskLocation = entry.getKey();
            String taskName = names.get(taskLocation);
            if (taskName == null) {
                continue;
            }
            TaskGroupLocation group = taskLocation.getTaskGroupLocation();
            byGroup.computeIfAbsent(group, ignored -> new HashMap<>())
                    .put(taskLocation, entry.getValue());
            namesByGroup
                    .computeIfAbsent(group, ignored -> new HashMap<>())
                    .put(taskLocation, taskName);
        }
        synchronized (this) {
            if (stopped || children.get(child.jobId) != child) {
                return;
            }
            for (Map.Entry<TaskGroupLocation, Map<TaskLocation, SeaTunnelMetricsContext>> entry :
                    byGroup.entrySet()) {
                TaskGroupLocation group = entry.getKey();
                if (!child.groups.containsKey(group)
                        && !child.retained.contains(group)
                        && !group.equals(child.lastGroup)) {
                    continue;
                }
                retainedMetrics.remove(group);
                retainedMetrics.put(
                        group, new RetainedMetrics(entry.getValue(), namesByGroup.get(group)));
            }
            evictExcessRetainedMetricsLocked();
        }
    }

    private void evictExcessRetainedMetricsLocked() {
        if (retainedMetrics.size() <= MAX_RETAINED_METRIC_GROUPS) {
            return;
        }
        Iterator<TaskGroupLocation> iterator = retainedMetrics.keySet().iterator();
        while (retainedMetrics.size() > MAX_RETAINED_METRIC_GROUPS && iterator.hasNext()) {
            TaskGroupLocation candidate = iterator.next();
            Child live = children.get(candidate.getJobId());
            if (live == null
                    || (!live.groups.containsKey(candidate)
                            && !live.retained.contains(candidate)
                            && !candidate.equals(live.lastGroup))) {
                iterator.remove();
            }
        }
        Iterator<TaskGroupLocation> fallback = retainedMetrics.keySet().iterator();
        while (retainedMetrics.size() > MAX_RETAINED_METRIC_GROUPS && fallback.hasNext()) {
            fallback.next();
            fallback.remove();
        }
    }

    /**
     * Publish worker-side metric snapshots (merging retained exited snapshots with live children
     * keyed by {@link TaskGroupLocation} to avoid both loss and double counting) without ever
     * blocking the Hazelcast metrics collector on IPC.
     */
    void provideMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        Map<TaskGroupLocation, RetainedMetrics> combined;
        List<Child> current;
        synchronized (this) {
            combined = new HashMap<>(retainedMetrics);
            current = new ArrayList<>(children.values());
        }
        for (Child child : current) {
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot = child.metrics;
            Map<TaskLocation, String> names = child.taskNames;
            if (snapshot.isEmpty() || names.isEmpty()) {
                continue;
            }
            Map<TaskGroupLocation, Map<TaskLocation, SeaTunnelMetricsContext>> liveByGroup =
                    new HashMap<>();
            Map<TaskGroupLocation, Map<TaskLocation, String>> liveNamesByGroup = new HashMap<>();
            for (Map.Entry<TaskLocation, SeaTunnelMetricsContext> entry : snapshot.entrySet()) {
                TaskLocation taskLocation = entry.getKey();
                String taskName = names.get(taskLocation);
                if (taskName == null) {
                    continue;
                }
                TaskGroupLocation group = taskLocation.getTaskGroupLocation();
                liveByGroup
                        .computeIfAbsent(group, ignored -> new HashMap<>())
                        .put(taskLocation, entry.getValue());
                liveNamesByGroup
                        .computeIfAbsent(group, ignored -> new HashMap<>())
                        .put(taskLocation, taskName);
            }
            liveByGroup.forEach(
                    (group, groupMetrics) ->
                            combined.put(
                                    group,
                                    new RetainedMetrics(
                                            groupMetrics, liveNamesByGroup.get(group))));
        }
        for (Map.Entry<TaskGroupLocation, RetainedMetrics> groupEntry : combined.entrySet()) {
            TaskGroupLocation group = groupEntry.getKey();
            RetainedMetrics retained = groupEntry.getValue();
            retained.metrics.forEach(
                    (location, value) -> {
                        String taskName = retained.taskNames.get(location);
                        if (taskName != null) {
                            value.provideDynamicMetrics(
                                    descriptor
                                            .copy()
                                            .withTag(
                                                    MetricTags.TASK_GROUP_LOCATION,
                                                    group.toString())
                                            .withTag(
                                                    MetricTags.JOB_ID,
                                                    String.valueOf(location.getJobId()))
                                            .withTag(
                                                    MetricTags.PIPELINE_ID,
                                                    String.valueOf(location.getPipelineId()))
                                            .withTag(
                                                    MetricTags.TASK_GROUP_ID,
                                                    String.valueOf(group.getTaskGroupId()))
                                            .withTag(
                                                    MetricTags.TASK_ID,
                                                    String.valueOf(location.getTaskID()))
                                            .withTag(MetricTags.TASK_NAME, taskName),
                                    context);
                        }
                    });
        }
    }

    private static final class RetainedMetrics {
        private final Map<TaskLocation, SeaTunnelMetricsContext> metrics;
        private final Map<TaskLocation, String> taskNames;

        RetainedMetrics(
                Map<TaskLocation, SeaTunnelMetricsContext> metrics,
                Map<TaskLocation, String> taskNames) {
            this.metrics = metrics;
            this.taskNames = taskNames;
        }
    }

    /** Two-phase startup reservation for one job while process launch runs outside the lock. */
    private static final class StartingChild {
        private final long jobId;
        private final Map<TaskGroupLocation, Deployment> groups = new HashMap<>();
        private final CompletableFuture<Child> ready = new CompletableFuture<>();
        // Only the launcher sets this stage. A rejected launch before any OS work is clean.
        private CompletionStage<Boolean> cleanup = CompletableFuture.completedFuture(true);
        private Path leaf;
        private boolean aborted;
        private boolean launchApproved;

        StartingChild(long jobId) {
            this.jobId = jobId;
        }
    }

    /** A location may be reused after restore while another pipeline keeps this JVM alive. */
    private static final class Deployment {
        private final long executionId;
        private final String sequence;
        private final CompletableFuture<TaskDeployState> result = new CompletableFuture<>();
        // All three flags are guarded by JobProcessManager.this.
        private boolean cancelRequested;
        private boolean dispatched;
        private boolean syncDeployFailed;

        Deployment(long executionId, String sequence) {
            this.executionId = executionId;
            this.sequence = sequence;
        }
    }

    /**
     * A process and its channel form one generation. {@link #groups}, {@link #retained}, {@link
     * #draining}, {@link #lastGroup}, {@link #lastExecutionId}, and {@link #finalState} are all
     * guarded by {@code JobProcessManager.this}.
     */
    private final class Child {
        private final long jobId;
        private final boolean localMaster =
                node.getThisAddress().equals(node.getMasterAddress())
                        && config.getClusterRole() != EngineConfig.ClusterRole.WORKER;
        private volatile Map<TaskLocation, SeaTunnelMetricsContext> metrics = Map.of();
        private volatile Map<TaskLocation, String> taskNames = Map.of();
        private final Map<TaskGroupLocation, Deployment> groups = new HashMap<>();
        /** FINISHED task groups kept reachable for late checkpoint callbacks until clean(). */
        private final Set<TaskGroupLocation> retained = new HashSet<>();
        /** True once stop() has been committed for this generation; blocks new attachments. */
        private boolean draining;
        // Even a rejected final deployment (no terminal report) must finish cleanup.
        private TaskGroupLocation lastGroup;
        private Long lastExecutionId;
        private TaskExecutionState finalState;
        // Startup ends at the first acknowledged deployment, not at ProcessBuilder.start().
        private long readyAt;
        private final Path leaf;
        private final Process process;
        private volatile boolean stopping;
        private final CompletionStage<Boolean> terminated;
        private final JobProcessChannel channel;
        // Bound concurrent checkpoint callback fan-out to the channel's reserved checkpoint
        // capacity so bursts wait cleanly instead of failing with channel overload.
        private final Semaphore checkpointCallbacks =
                new Semaphore(JobProcessChannel.RESERVED_CHECKPOINT_PENDING);

        Child(StartingChild pending) throws IOException {
            this.jobId = pending.jobId;
            ProcessBuilder builder =
                    new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                            "-Xmx" + config.getJobProcessHeapMb() + "m",
                            "-XX:+ExitOnOutOfMemoryError",
                            "-Dseatunnel.logs.file_name=worker-process-"
                                    + node.getThisAddress().getPort()
                                    + "-"
                                    + jobId,
                            "-cp",
                            System.getProperty(
                                    "surefire.real.class.path",
                                    System.getProperty("java.class.path")),
                            JobProcessMain.class.getName(),
                            Long.toString(jobId),
                            Long.toString(haltMillis));
            for (String key :
                    List.of(
                            "file.encoding",
                            "seatunnel.config",
                            "SEATUNNEL_HOME",
                            "seatunnel.home",
                            "log4j2.configurationFile",
                            "seatunnel.logs.path")) {
                if (System.getProperty(key) != null) {
                    builder.command().add(1, "-D" + key + "=" + System.getProperty(key));
                }
            }
            builder.redirectError(ProcessBuilder.Redirect.INHERIT);
            leaf =
                    limits == null
                            ? null
                            : limits.prepare(
                                    jobId,
                                    path -> {
                                        pending.leaf = path;
                                        pending.cleanup = CompletableFuture.completedFuture(false);
                                    });
            pending.leaf = leaf;
            try {
                checkLaunchMemory(pending);
                process = JobProcessReplies.start(builder, leaf);
            } catch (IOException | RuntimeException e) {
                if (leaf != null) {
                    pending.cleanup =
                            CompletableFuture.completedFuture(JobProcessCgroup.remove(leaf));
                }
                throw e;
            }
            // Draining a busy cgroup can take ten seconds. Keep this off the JDK process
            // completion thread so a single failed job cannot stall unrelated process exits.
            terminated =
                    process.onExit()
                            .thenApplyAsync(
                                    ignored -> leaf == null || JobProcessCgroup.remove(leaf),
                                    CompletableFuture.EXECUTOR);
            pending.cleanup = terminated;
            SupplierWithException<InputStream, IOException> replies;
            try {
                replies = JobProcessReplies.worker(process);
                JobProcessMain.writeSettings(config, leaf, process.getOutputStream());
            } catch (IOException | RuntimeException error) {
                process.destroyForcibly();
                throw error;
            }
            channel =
                    new JobProcessChannel(
                            (InternalSerializationService) node.getSerializationService(),
                            replies,
                            process.getOutputStream(),
                            failure -> {
                                if (!stopping && process.isAlive()) {
                                    log.warn(
                                            "Closing job {} JVM {} after channel loss",
                                            jobId,
                                            process.pid(),
                                            failure);
                                    process.destroyForcibly();
                                }
                            });
        }

        void start() {
            terminated.whenCompleteAsync(
                    (clean, error) -> {
                        if (Boolean.TRUE.equals(clean)) {
                            exited(this);
                        } else {
                            channel.close();
                            if (leaf != null) {
                                synchronized (JobProcessManager.this) {
                                    failedCleanup.put(jobId, leaf);
                                }
                                if (JobProcessCgroup.isEmpty(leaf)) {
                                    exited(this);
                                }
                            }
                            log.error(
                                    "Cannot confirm cleanup for job {} PID {}. Retaining worker capacity until cleanup succeeds",
                                    jobId,
                                    process.pid(),
                                    error);
                        }
                    },
                    executor);
            channel.start(this::handle);
            log.info(
                    "Worker {} launched job {} JVM {}",
                    node.getThisAddress(),
                    jobId,
                    process.pid());
        }

        void stop() {
            // Process.destroy() closes stdin, which the child treats as worker loss and
            // handles with halt(). Request a normal exit while keeping the pipe open instead.
            stopping = true;
            try {
                if (process.isAlive()) {
                    channel.request("shutdown");
                }
                if (!process.waitFor(3, TimeUnit.SECONDS)) {
                    process.toHandle().destroyForcibly();
                    process.waitFor(3, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                process.toHandle().destroyForcibly();
                Thread.currentThread().interrupt();
            } finally {
                channel.close();
            }
            if (!process.isAlive()) {
                // During worker shutdown the executor may be stopped as soon as close returns.
                boolean clean = terminated.toCompletableFuture().join();
                synchronized (JobProcessManager.this) {
                    if (stopped && clean) {
                        children.remove(jobId, this);
                    }
                }
            }
        }

        /** Tears down an unpublished child created for a stopped or fully-canceled startup. */
        void destroyUnused() {
            stopping = true;
            try {
                process.toHandle().destroyForcibly();
                process.waitFor(3, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                channel.close();
            }
            if (!process.isAlive()) {
                // Preserve the cancellation acknowledgement ordering on normal cleanup.
                // An exceptional completion is handled by releaseUnpublished as well.
                terminated.handle((clean, error) -> clean).toCompletableFuture().join();
            }
        }

        // A member can retain a stale view of its own slots during a partition. Ask the
        // coordinator via the worker-level batched ownership RPC, never a local slot cache.
        private Map<TaskGroupLocation, Byte> verifyOwned(Set<TaskGroupLocation> requested) {
            if (!node.isRunning()) {
                Map<TaskGroupLocation, Byte> revoked = new HashMap<>(requested.size());
                for (TaskGroupLocation group : requested) {
                    revoked.put(group, CheckTaskGroupOwnershipOperation.REVOKED);
                }
                return revoked;
            }
            if (localMaster && node.getThisAddress().equals(node.getMasterAddress())) {
                Map<TaskGroupLocation, Byte> owned = new HashMap<>(requested.size());
                for (TaskGroupLocation group : requested) {
                    owned.put(group, CheckTaskGroupOwnershipOperation.OWNED);
                }
                return owned;
            }
            if (requested.isEmpty()) {
                return Map.of();
            }
            CompletableFuture<Map<TaskGroupLocation, Byte>> future =
                    ownershipBatcher.check(requested);
            try {
                return future.get(leaseMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                future.cancel(false);
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (ExecutionException | TimeoutException e) {
                future.cancel(false);
                throw new IllegalStateException("Cannot verify owner for " + requested, e);
            }
        }

        private boolean owns(TaskGroupLocation group) {
            return Byte.valueOf(CheckTaskGroupOwnershipOperation.OWNED)
                    .equals(verifyOwned(Set.of(group)).get(group));
        }

        /**
         * Verifies whether this child may renew its lease.
         *
         * <p>Return / exception contract with {@link JobProcessLease#watch}:
         *
         * <ul>
         *   <li>Returns {@code true} only when ownership is confirmed ({@code OWNED}).
         *   <li>Returns {@code false} on confirmed revocation ({@code REVOKED}), causing the child
         *       to halt immediately.
         *   <li>Throws {@link IllegalStateException} on {@code RETRYABLE} (master switch recovery
         *       or transient per-job lookup fault) so the child does NOT renew its lease but may
         *       retry within its existing hard deadline.
         * </ul>
         */
        private boolean renewLease() {
            if (!node.isRunning()) {
                return false;
            }
            Map<TaskGroupLocation, Deployment> active = new HashMap<>();
            Set<TaskGroupLocation> retainedCopy = Set.of();
            synchronized (JobProcessManager.this) {
                // A force stop can release a slot before a blocked task exits. Even a
                // colocated master must fence this JVM. FINISHED callbacks need no live slot.
                for (Map.Entry<TaskGroupLocation, Deployment> entry : groups.entrySet()) {
                    Deployment deployment = entry.getValue();
                    if (deployment.dispatched) {
                        if (!hasAllocation(jobId, deployment)) {
                            return false;
                        }
                        active.put(entry.getKey(), deployment);
                    }
                }
                if (localMaster && node.getThisAddress().equals(node.getMasterAddress())) {
                    return true;
                }
                if (active.isEmpty() && !retained.isEmpty()) {
                    retainedCopy = new HashSet<>(retained);
                }
            }
            if (!active.isEmpty()) {
                Map<TaskGroupLocation, Byte> statuses = verifyOwned(active.keySet());
                boolean retryable = false;
                for (Map.Entry<TaskGroupLocation, Deployment> entry : active.entrySet()) {
                    TaskGroupLocation group = entry.getKey();
                    byte status =
                            statuses.getOrDefault(group, CheckTaskGroupOwnershipOperation.REVOKED);
                    if (status == CheckTaskGroupOwnershipOperation.OWNED) {
                        continue;
                    }
                    synchronized (JobProcessManager.this) {
                        if (groups.get(group) != entry.getValue()) {
                            continue;
                        }
                    }
                    if (status == CheckTaskGroupOwnershipOperation.REVOKED) {
                        return false;
                    }
                    retryable = true;
                }
                if (retryable) {
                    throw new IllegalStateException(
                            "Ownership temporarily unresolved during master recovery for job "
                                    + jobId);
                }
                return true;
            }
            if (!retainedCopy.isEmpty()) {
                Map<TaskGroupLocation, Byte> statuses = verifyOwned(retainedCopy);
                boolean anyRetryable = false;
                for (TaskGroupLocation group : retainedCopy) {
                    byte status =
                            statuses.getOrDefault(group, CheckTaskGroupOwnershipOperation.REVOKED);
                    if (status == CheckTaskGroupOwnershipOperation.OWNED) {
                        return true;
                    }
                    if (status == CheckTaskGroupOwnershipOperation.RETRYABLE) {
                        anyRetryable = true;
                    }
                }
                if (anyRetryable) {
                    throw new IllegalStateException(
                            "Retained ownership temporarily unresolved during master recovery for job "
                                    + jobId);
                }
                // All retained groups are definitively gone on the master; retire orphaned child.
                return false;
            }
            return true;
        }

        /**
         * Handles child-to-parent IPC commands. Rejects any command if this {@link Child} is no
         * longer the current entry in {@link #children}. Runs on the lease pool for {@code lease},
         * control pool for {@code status}, and handler pool for task/metrics/counter RPCs.
         */
        private Object handle(String command, ObjectDataInput data) throws Exception {
            synchronized (JobProcessManager.this) {
                if (stopped || children.get(jobId) != this) {
                    throw new IOException("Stale job process " + jobId);
                }
            }
            switch (command) {
                case "lease":
                    long before = System.nanoTime();
                    try {
                        return renewLease();
                    } finally {
                        long now = System.nanoTime();
                        if (now - before >= TimeUnit.MILLISECONDS.toNanos(leaseMillis) / 2) {
                            slowLeaseAt = now;
                        }
                    }
                case JobProcessChannel.CHECKPOINT_MASTER:
                case "master":
                    Operation masterOperation = data.readObject();
                    if (!permitsMasterOperation(masterOperation, jobId)) {
                        throw new IOException("Unsupported master operation for job " + jobId);
                    }
                    return NodeEngineUtil.sendOperationToMasterNode(node, masterOperation)
                            .get(55, TimeUnit.SECONDS);
                case "member":
                    Operation op = data.readObject();
                    if (!(op instanceof TracingOperation)
                            || !((TracingOperation) op).targetsJob(jobId)) {
                        throw new IOException("Invalid task destination for job " + jobId);
                    }
                    Address member = data.readObject();
                    // A split request can synchronously assign a split whose reader sends an
                    // event back to the enumerator. Re-entering Hazelcast for each local hop
                    // would pin one generic operation thread per nested call.
                    if (node.getThisAddress().equals(member)) {
                        return channel.request("invoke", op, node.getThisAddress())
                                .get(55, TimeUnit.SECONDS);
                    }
                    return NodeEngineUtil.sendOperationToMemberNode(node, op, member)
                            .get(55, TimeUnit.SECONDS);
                case "status":
                    TaskExecutionState state = data.readObject();
                    TaskGroupLocation group = state.getTaskGroupLocation();
                    Deployment deployed;
                    synchronized (JobProcessManager.this) {
                        deployed = groups.get(group);
                    }
                    if (deployed == null) {
                        throw new IOException("Unknown terminal group " + group);
                    }
                    TaskExecutionState withExecutionId =
                            state.withExecutionId(deployed.executionId);
                    deployed.result.thenAcceptAsync(
                            result -> {
                                if (result.isSuccess()) {
                                    release(this, group, deployed, withExecutionId);
                                }
                            },
                            executor);
                    return null;
                case "event":
                    owner.reportEvent(data.readObject());
                    return null;
                case "report":
                    Map<TaskLocation, SeaTunnelMetricsContext> snapshot = data.readObject();
                    if (snapshot.keySet().stream().anyMatch(key -> key.getJobId() != jobId)) {
                        throw new IOException("Invalid metric owner for job " + jobId);
                    }
                    Map<TaskLocation, String> names = data.readObject();
                    if (names.keySet().stream().anyMatch(key -> key.getJobId() != jobId)) {
                        throw new IOException("Invalid metric name owner for job " + jobId);
                    }
                    taskNames = names;
                    metrics = snapshot;
                    // Retain worker-side counters before forwarding to master so final batch
                    // history queries still see them after child exit or transient master errors.
                    retainReportedMetrics(this, snapshot, names);
                    return NodeEngineUtil.sendOperationToMasterNode(
                                    node, new ReportMetricsOperation(snapshot))
                            .get(55, TimeUnit.SECONDS);
                case "metrics":
                    TaskLocation target = data.readObject();
                    if (target.getJobId() != jobId) {
                        throw new IOException("Invalid metric owner for job " + jobId);
                    }
                    return stores.metricsSnapshotStore()
                            .getOrDefault(target, new SeaTunnelMetricsContext());
                case "ended":
                    TaskGroupLocation location = data.readObject();
                    if (location.getJobId() != jobId) {
                        throw new IOException("Invalid task owner for job " + jobId);
                    }
                    SeaTunnelServer server = node.getService(SeaTunnelServer.SERVICE_NAME);
                    return server.taskIsEnded(location);
                default:
                    return counter(command, data);
            }
        }

        private Object counter(String command, ObjectDataInput data) throws IOException {
            String key = data.readObject();
            if (!StateStoreErrorHandlerCounter.belongsToJob(key, jobId)) {
                throw new IOException("Invalid counter owner for job " + jobId);
            }
            CounterStateStore<String> store = stores.errorHandlerCounterStore();
            switch (command) {
                case "initialize":
                    return store.initializeIfAbsent(key, data.<Long>readObject());
                case "get":
                    return store.get(key);
                case "add":
                    return store.addAndGet(key, data.<Long>readObject());
                case "set":
                    store.set(key, data.<Long>readObject());
                    return null;
                case "remove":
                    store.remove(key);
                    return null;
                default:
                    throw new IOException("Unknown job process request " + command);
            }
        }
    }
}
