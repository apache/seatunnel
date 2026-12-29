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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupExecutionBackend;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.error.StateStoreErrorHandlerCounter;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastOverloadException;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.properties.ClusterProperty;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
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
 *   <li>Each entry in {@link #jobProcesses} owns the same group registry from launch to exit.
 *       Capacity includes distinct jobs with granted slots, pending launches and processes awaiting
 *       cleanup.
 *   <li>Blocking launch work (cgroup preparation, OS process start, pipe bootstrap, settings write,
 *       and launch-failure cleanup) always runs outside {@code synchronized (this)} so slow startup
 *       of one job never stalls lease renewals of unrelated jobs.
 *   <li>{@link Child#groups} tracks actively executing or deploying task groups; {@link
 *       Child#retained} tracks {@code FINISHED} task groups kept reachable for late checkpoint
 *       callbacks until {@link #clean(TaskGroupLocation)} arrives or lease ownership is revoked.
 *   <li>{@link #metrics} retains worker counters across JVM exit independently of checkpoint
 *       ownership. Cleaning or replacing a task group clears both live and final counters.
 * </ul>
 */
@Slf4j
public final class JobProcessManager implements TaskGroupExecutionBackend {
    private static final long CLEANUP_GRACE_NANOS = TimeUnit.SECONDS.toNanos(30);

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

        default void afterLaunch(Process process) throws IOException {}

        default void beforeReaderStart(Process process) {}
    }

    /** Guarded by {@code this}: one generation per local job, including startup. */
    private final Map<Long, Generation> jobProcesses = new HashMap<>();
    // A local receipt outlives the child. Recovery must still find it until the Master responds.
    private final Map<TaskGroupLocation, Deployment> pendingTerminals = new HashMap<>();
    // A failed rmdir must keep the reservation, but an empty leaf cannot run a task.
    // Only generations whose OS exit observer failed need a heartbeat fallback.
    private final Set<Generation> unconfirmedExits = new HashSet<>();
    private final Map<Long, Path> pendingCleanup = new HashMap<>();
    private final JobProcessMetrics metrics = new JobProcessMetrics();

    // A slot can outlive its process or be released before the last checkpoint callback.
    // Count the union of slot allocations, pending launches and live generations exactly once.
    private final Map<Long, Set<String>> slotsPerJob = new HashMap<>();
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
    // Passed to JobProcessRunner. Even a frozen worker cannot keep a child alive past this
    // interval without a confirmed renewal. Never exceed half the membership timeout.
    private final long haltMillis;
    private final LaunchHook launchHook;
    /** Guarded by {@code this}: set on {@link #close()} to block new deployments and launches. */
    private boolean stopped;

    public JobProcessManager(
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
        retryUnconfirmedExits();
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

    private void retryUnconfirmedExits() {
        List<Generation> pending;
        synchronized (this) {
            if (unconfirmedExits.isEmpty()) {
                return;
            }
            pending = List.copyOf(unconfirmedExits);
        }
        for (Generation generation : pending) {
            Process process = generation.launcher.process;
            if (process != null && process.isAlive()) {
                continue;
            }
            synchronized (this) {
                if (!unconfirmedExits.remove(generation)) {
                    continue;
                }
            }
            // OS death is now certain. A delegated leaf still needs its own cleanup.
            observeExit(generation, generation.launcher.leaf == null, null);
        }
    }

    private void retryCleanup() {
        Map<Long, Path> pending;
        synchronized (this) {
            pending = Map.copyOf(pendingCleanup);
        }
        pending.forEach(
                (jobId, leaf) -> {
                    if (!JobProcessCgroup.isEmpty(leaf)) {
                        return;
                    }
                    Child child;
                    synchronized (this) {
                        child = liveChild(jobId);
                    }
                    if (child != null && leaf.equals(child.leaf)) {
                        // Terminal reports may retry while the master is unavailable.
                        executor.execute(() -> exited(child));
                    }
                    try {
                        Files.deleteIfExists(leaf);
                        synchronized (this) {
                            pendingCleanup.remove(jobId, leaf);
                        }
                    } catch (IOException busy) {
                        log.debug("Job cgroup is still busy: {}", leaf, busy);
                    }
                });
    }

    private Map<Long, Path> liveLeaves() {
        Map<Long, Path> leaves = new HashMap<>();
        synchronized (this) {
            jobProcesses.forEach(
                    (id, generation) -> {
                        Child child = generation.child;
                        if (child != null && child.leaf != null) {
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
        slotsPerJob.computeIfAbsent(jobId, ignored -> new HashSet<>()).add(sequence);
        return true;
    }

    /** Release only the matching allocation. Process exit has an independent lifetime. */
    public synchronized void releaseSlot(long jobId, String sequence) {
        Set<String> slots = slotsPerJob.get(jobId);
        if (slots != null && slots.remove(sequence) && slots.isEmpty()) {
            slotsPerJob.remove(jobId);
        }
    }

    // Direct deployments have no slot. A released token must never authorize a later attempt.
    private boolean hasAllocation(long jobId, Deployment deployment) {
        return deployment.claim.getSequence() == null
                || slotsPerJob
                        .getOrDefault(jobId, Set.of())
                        .contains(deployment.claim.getSequence());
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
        if (!pendingCleanup.isEmpty()) {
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
            for (Generation generation : jobProcesses.values()) {
                Child child = generation.child;
                if (child == null) {
                    continue;
                }
                if (child.channel.underPressure()) {
                    return "IPC backlog";
                }
            }
        }
        return protection.busy();
    }

    private Set<Long> chargedJobs() {
        Set<Long> jobs = new HashSet<>(slotsPerJob.keySet());
        jobs.addAll(jobProcesses.keySet());
        jobs.addAll(pendingCleanup.keySet());
        return jobs;
    }

    private String refusal(long jobId) {
        int maximum = config.getJobProcessMaxSlots();
        Set<String> slots = slotsPerJob.get(jobId);
        if (maximum > 0 && slots != null && slots.size() >= maximum) {
            return "job-process-max-slots";
        }
        Generation generation = jobProcesses.get(jobId);
        if (generation != null) {
            Child child = generation.child;
            if (child == null) {
                return generation.aborted ? "cleanup pending" : null;
            }
            return child.draining || !child.process.isAlive() || protection.full(child.leaf)
                    ? "process unavailable"
                    : null;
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
            for (Generation generation : jobProcesses.values()) {
                Child child = generation.child;
                if (child == null) {
                    continue;
                }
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
    @Override
    public TaskDeployState deploy(TaskExecutionService host, TaskGroupImmutableInformation info) {
        return deploy(info);
    }

    public TaskDeployState deploy(TaskGroupImmutableInformation info) {
        return deploy(info, null);
    }

    /**
     * Local and remote slot deployments supply their allocation sequence. Direct callers without a
     * slot must still pass the same process limits.
     */
    @Override
    public TaskDeployState deploy(
            TaskExecutionService host, TaskGroupImmutableInformation info, String sequence) {
        return deploy(info, sequence);
    }

    public TaskDeployState deploy(TaskGroupImmutableInformation info, String sequence) {
        TaskGroupLocation location = info.getTaskGroupLocation();
        long jobId = info.getJobId();
        Deployment deployment =
                new Deployment(info.getExecutionId(), new OwnershipClaim(location, sequence));
        Child child;
        Generation pending;
        boolean launcher;
        Deployment previous;

        synchronized (this) {
            if (stopped
                    || pendingCleanup.containsKey(jobId)
                    || location.getJobId() != jobId
                    || !hasAllocation(jobId, deployment)) {
                return TaskDeployState.failed(
                        new IllegalStateException("Cannot deploy " + location));
            }
            // A new Master can replay DEPLOYING after the child finished and was released.
            Deployment ending = pendingTerminals.get(location);
            if (ending != null
                    && ending.executionId == deployment.executionId
                    && !active(location)
                    && ending.result.isDone()) {
                return Objects.equals(ending.claim.getSequence(), sequence)
                        ? ending.result.getNow(null)
                        : TaskDeployState.failed(
                                new IllegalStateException("Another grant owns " + location));
            }
            pending = jobProcesses.get(jobId);
            launcher = pending == null;
            if (launcher) {
                // An accepted slot already passed admission. Direct deployments still need it.
                if (!slotsPerJob.containsKey(jobId)) {
                    String reason = pressure();
                    if (reason == null) {
                        reason = refusal(jobId);
                    }
                    if (reason != null) {
                        return TaskDeployState.failed(
                                new IllegalStateException(
                                        "Worker " + reason + " reached for " + location));
                    }
                }
                pending = new Generation(jobId);
                jobProcesses.put(jobId, pending);
            }
            child = pending.child;
            if (pending.aborted
                    || (child != null
                            && (child.draining
                                    || !child.process.isAlive()
                                    || (child.groups.isEmpty() && child.retained.isEmpty())))) {
                return TaskDeployState.failed(
                        new IllegalStateException("Previous process is exiting for " + location));
            }
            previous = pending.groups.putIfAbsent(location, deployment);
            if (previous == null) {
                pendingTerminals.remove(location);
                if (child != null) {
                    child.retained.remove(location);
                }
                metrics.remove(location, child == null ? null : child.liveMetrics);
            }
        }

        if (previous != null) {
            // A retry at the same location can overlap cancellation of the old attempt.
            if (previous.executionId != deployment.executionId
                    || !Objects.equals(previous.claim.getSequence(), sequence)) {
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
            Generation pending,
            TaskGroupLocation location,
            Deployment deployment,
            TaskGroupImmutableInformation info) {
        Child launched = null;
        boolean published;
        try {
            launchHook.beforeLaunch(pending.jobId);
            launched = new Child(pending);
            published = publish(pending, launched);
        } catch (IOException | RuntimeException | Error failure) {
            return abortLaunch(pending, launched, failure);
        }
        if (!published) {
            return abortLaunch(pending, launched, null);
        }
        pending.ready.complete(launched);
        return deployReserved(launched, location, deployment, info);
    }

    /** Only a started channel can own deployments. No IPC request is awaited under this lock. */
    private synchronized boolean publish(Generation pending, Child launched) throws IOException {
        if (stopped || jobProcesses.get(pending.jobId) != pending || pending.aborted) {
            throw new IOException(
                    "Job process manager stopped during launch for job " + pending.jobId);
        }
        if (!pending.groups.isEmpty()
                && pending.groups.values().stream().allMatch(d -> d.cancelRequested)) {
            pending.aborted = true;
            return false;
        }
        launched.start();
        pending.child = launched;
        launched.cleanup.whenCompleteAsync(
                (clean, error) -> observeExit(pending, clean, error), executor);
        return true;
    }

    /** Resolve every waiter before terminal delivery. A null failure means all groups canceled. */
    private TaskDeployState abortLaunch(Generation pending, Child child, Throwable failure) {
        Map<TaskGroupLocation, Deployment> groups;
        synchronized (this) {
            pending.aborted = true;
            groups = pending.detachGroups();
        }
        try {
            if (child == null) {
                pending.launcher.abort();
            } else {
                child.destroyUnused();
            }
        } catch (RuntimeException | Error cleanupFailure) {
            if (failure != null) {
                failure.addSuppressed(cleanupFailure);
            }
            log.error("Failed to stop unpublished job JVM {}", pending.jobId, cleanupFailure);
        } finally {
            pending.launcher.cleanup.whenComplete(
                    (clean, error) -> observeExit(pending, clean, error));
        }
        TaskDeployState result =
                failure == null ? TaskDeployState.success() : TaskDeployState.failed(failure);
        groups.values().forEach(group -> group.result.complete(result));
        if (failure == null) {
            pending.ready.complete(null);
        } else {
            pending.ready.completeExceptionally(failure);
        }
        groups.forEach(
                (location, group) -> {
                    if (group.cancelRequested) {
                        submitTerminal(
                                new TaskExecutionState(
                                        location, ExecutionState.CANCELED, group.executionId));
                    }
                });
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        return result;
    }

    /** Read the submitted job options once per launch, outside the registry lock. */
    private int jobHeapMb(long jobId) {
        JobInfo job =
                node.getHazelcastInstance()
                        .<Long, JobInfo>getMap(Constant.IMAP_RUNNING_JOB_INFO)
                        .get(jobId);
        if (job == null) {
            // Direct deployments have no master-side JobInfo.
            return config.getJobProcessHeapMb();
        }
        JobImmutableInformation info =
                node.getSerializationService().toObject(job.getJobImmutableInformation());
        return jobHeapMb(config, info.getJobConfig().getEnvOptions());
    }

    static int jobHeapMb(EngineConfig config, Map<String, Object> options) {
        String key = EnvCommonOptions.JOB_PROCESS_HEAP_MB.key();
        if (!options.containsKey(key)) {
            return config.getJobProcessHeapMb();
        }
        int requested;
        try {
            requested = Integer.parseInt(String.valueOf(options.get(key)));
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException(key + " must be an integer in MiB", invalid);
        }
        int limit = config.jobProcessHeapLimitMb();
        if (requested <= 0 || requested > limit) {
            throw new IllegalArgumentException(
                    key
                            + " must be between 1 and "
                            + limit
                            + " MiB on this worker, got "
                            + requested);
        }
        return requested;
    }

    private void checkLaunchMemory(Generation pending) throws IOException {
        if (!config.isWorkerLoadEnabled()) {
            return;
        }
        // A sibling JVM can grow between the slot grant and fork. Refresh outside the registry
        // lock, without advancing the heartbeat or CPU/GC recovery counters.
        protection.sample(liveLeaves(), WorkerLoadProtection.Trigger.LAUNCH);
        synchronized (this) {
            // Slot grants still charge every claim. If memory shrank, commit only launches that
            // fit now. Counting reservations that have not yet been approved could block
            // every launch even when there is enough memory for one JVM.
            int committed = 0;
            for (Generation other : jobProcesses.values()) {
                if (other.child != null || other.launchApproved) {
                    committed++;
                }
            }
            if (stopped
                    || pending.aborted
                    || jobProcesses.get(pending.jobId) != pending
                    || !pendingCleanup.isEmpty()
                    || new Headroom(committed).memory <= 0) {
                throw new IOException(
                        "Unsafe worker load or insufficient memory for reserved job "
                                + pending.jobId);
            }
            pending.launchApproved = true;
        }
    }

    /**
     * The launcher owns OS exit and cgroup removal for the lifetime of a generation. Both bootstrap
     * failure and normal exit come here. Only a published child can lose live tasks.
     */
    private void observeExit(Generation generation, Boolean clean, Throwable failure) {
        Child child = generation.child;
        if (!Boolean.TRUE.equals(clean)) {
            Path leaf = generation.launcher.leaf;
            Process process = generation.launcher.process;
            log.error(
                    "Cleanup not confirmed for job {}. Retaining capacity",
                    generation.jobId,
                    failure);
            if (child != null) {
                child.channel.close();
            }
            synchronized (this) {
                if (leaf == null || (process != null && process.isAlive())) {
                    unconfirmedExits.add(generation);
                    return;
                }
                pendingCleanup.put(generation.jobId, leaf);
            }
            if (child != null && !JobProcessCgroup.isEmpty(leaf)) {
                return;
            }
        }
        if (child != null) {
            exited(child);
        } else {
            synchronized (this) {
                jobProcesses.remove(generation.jobId, generation);
            }
        }
    }

    /** Joins an in-flight startup for a sibling group of the same job outside the manager lock. */
    private TaskDeployState awaitLaunchAndDeploy(
            Generation pending,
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
     *   <li>Only a successful {@link Deployment#result} permits {@link #exited} to report a lost
     *       group. Synchronous failures already reach the master through the deploy reply.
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
            if (!child.owns(deployment.claim)) {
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
                    || jobProcesses.get(child.jobId) != child.generation
                    || child.draining
                    || !child.process.isAlive()) {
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
            // A lost reply does not prove that the child rejected the deployment. Keep the
            // reservation until the exit callback has fenced every writer in this generation.
            child.channel.close();
            // PhysicalVertex also initiates recovery on a synchronous deployment failure.
            // Wait for the same cleanup as exited(), never for its executor or a master RPC.
            try {
                // Allow the ten-second drain plus time for OS exit, without pinning a
                // deployment thread forever if the operating system cannot reap the JVM.
                if (!child.cleanup.toCompletableFuture().get(15, TimeUnit.SECONDS)) {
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
    @Override
    public boolean isGroupActive(TaskExecutionService host, TaskGroupLocation location) {
        return active(location);
    }

    public boolean isGroupActive(TaskGroupLocation location) {
        return active(location);
    }

    /** Read both states under one lock so release and redeployment cannot split the probe. */
    public synchronized Object probeExecution(TaskGroupLocation location) {
        if (active(location)) {
            return true;
        }
        Long pending = pendingTerminalExecution(location);
        return pending == null ? Boolean.FALSE : pending;
    }

    /** A pending notification is neither an active task nor a retained checkpoint callback. */
    public synchronized Long pendingTerminalExecution(TaskGroupLocation location) {
        Deployment pending = pendingTerminals.get(location);
        return pending == null ? null : pending.executionId;
    }

    synchronized boolean active(TaskGroupLocation location) {
        Generation generation = jobProcesses.get(location.getJobId());
        return generation != null
                && (generation.groups.containsKey(location)
                        || (generation.child != null
                                && location.equals(generation.child.lastGroup)));
    }

    @Override
    public boolean forward(
            TaskExecutionService host, TaskLocation target, TracingOperation operation) {
        invoke(target, operation);
        return true;
    }

    void invoke(TaskLocation target, TracingOperation operation) {
        Child child = lookup(target.getTaskGroupLocation());
        if (child == null) {
            throw new IllegalStateException("No process for " + target);
        }
        // Restore and start fan out to all subtasks. Share the bounded checkpoint path so a
        // burst of start notifications cannot exhaust the ordinary handlers needed by task RPCs.
        if (operation instanceof NotifyTaskRestoreOperation
                || operation instanceof NotifyTaskStartOperation
                || operation instanceof CheckpointFinishedOperation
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
        child.channel.invoke(operation, operation.getCallerAddress()).join();
    }

    /** Never send a cancel ahead of a deploy, or redirect it to a replacement child. */
    @Override
    public void cancel(TaskExecutionService host, TaskGroupLocation location) {
        cancel(location);
    }

    public void cancel(TaskGroupLocation location) {
        Child child;
        Deployment deployment;
        synchronized (this) {
            Generation generation = jobProcesses.get(location.getJobId());
            if (generation == null) {
                return;
            }
            child = generation.child;
            deployment = generation.groups.get(location);
            if (deployment == null) {
                if (child != null
                        && location.equals(child.lastGroup)
                        && child.finalState == null
                        && child.finalReceipt == null) {
                    // Deployment was rejected, but the master saw an active group during cleanup.
                    child.finalState =
                            new TaskExecutionState(
                                    location, ExecutionState.CANCELED, child.lastExecutionId);
                }
                return;
            }
            if (deployment.cancelRequested || deployment.terminal != null) {
                return;
            }
            deployment.cancelRequested = true;
            if (child == null || !deployment.dispatched) {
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
                                || deployment.terminal != null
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
                                        } else {
                                            // An acknowledgement confirms delivery, not task exit.
                                            synchronized (JobProcessManager.this) {
                                                deployment.beginCleanup();
                                            }
                                        }
                                    });
                });
    }

    /**
     * Releases worker-retained final metrics and any retained {@code FINISHED} task group context.
     * Stops the child JVM once the last retained group is cleaned and no active groups remain.
     */
    @Override
    public void clean(TaskExecutionService host, TaskGroupLocation location) {
        clean(location);
    }

    /** Keep the Hazelcast operation thread free while the last child drains. */
    public CompletableFuture<Void> cleanAsync(TaskGroupLocation location) {
        return CompletableFuture.runAsync(() -> clean(location), executor);
    }

    public void clean(TaskGroupLocation location) {
        Child child;
        boolean stopChild = false;
        synchronized (this) {
            child = lookup(location);
            // A clean for a finished attempt may arrive after the location has been reused.
            if (child != null && child.groups.containsKey(location)) {
                return;
            }
            metrics.remove(location, child == null ? null : child.liveMetrics);
            if (child == null || child.draining) {
                return;
            }
            boolean removedRetained = child.retained.remove(location) != null;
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
            pendingTerminals.clear();
            // Keep ownership visible to concurrent probes until each exit is confirmed.
            remaining = liveChildren();
        }
        Throwable first = null;
        for (Child child : remaining) {
            try {
                child.stop();
            } catch (RuntimeException | Error failure) {
                if (first == null) {
                    first = failure;
                } else {
                    first.addSuppressed(failure);
                }
            }
        }
        if (first instanceof Error) {
            throw (Error) first;
        }
        if (first != null) {
            throw (RuntimeException) first;
        }
    }

    private synchronized Child lookup(TaskGroupLocation location) {
        return liveChild(location.getJobId());
    }

    private Child liveChild(long jobId) {
        Generation generation = jobProcesses.get(jobId);
        return generation == null ? null : generation.child;
    }

    private List<Child> liveChildren() {
        List<Child> result = new ArrayList<>();
        for (Generation generation : jobProcesses.values()) {
            if (generation.child != null) {
                result.add(generation.child);
            }
        }
        return result;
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
                    || jobProcesses.get(child.jobId) != child.generation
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
                child.retained.put(group, deployment.claim);
            } else if (child.groups.isEmpty()) {
                boolean otherPipelineRetained =
                        child.retained.keySet().stream()
                                .anyMatch(r -> r.getPipelineId() != group.getPipelineId());
                if (!otherPipelineRetained) {
                    // A bounded stop may time out or be interrupted. The exit callback owns the
                    // reservation and final notification even when stop returns before OS exit.
                    child.retained.clear();
                    child.draining = true;
                    child.lastGroup = group;
                    child.lastExecutionId = deployment.executionId;
                    if (!rejected && deployment.terminal != null) {
                        child.finalReceipt = deployment.terminal;
                    } else {
                        child.finalState = terminal;
                    }
                    stopChild = true;
                }
            }
        }
        if (stopChild) {
            child.stop();
        } else if (!rejected && deployment.terminal != null) {
            deployment.terminal.fenced.complete(null);
        } else if (terminal != null) {
            submitTerminal(terminal);
        }
    }

    /**
     * Runs after OS exit once the managed group is empty, even if its directory is still busy.
     * Removes {@code child} from {@link #jobProcesses}, delivers {@link Child#finalState} if
     * present, and asynchronously reports {@code FAILED} (carrying each group's {@code
     * executionId}) only for active deployments that did not already return a synchronous deploy
     * failure. Retained {@code FINISHED} groups are never reported as failed.
     */
    private void exited(Child child) {
        List<Map.Entry<TaskGroupLocation, Deployment>> lost;
        TaskExecutionState finalState;
        synchronized (this) {
            if (!jobProcesses.remove(child.jobId, child.generation) || stopped) {
                return;
            }
            lost = new ArrayList<>(child.groups.entrySet());
            finalState = child.finalState;
        }
        child.channel.close();
        if (config.isWorkerLoadEnabled() && !lost.isEmpty()) {
            // A retry can arrive before the next heartbeat. Refresh the old JVM's memory
            // footprint off the exit path without advancing the CPU/GC recovery window.
            CompletableFuture.runAsync(
                    () -> protection.sample(liveLeaves(), WorkerLoadProtection.Trigger.EXIT));
        }
        if (child.finalReceipt != null) {
            child.finalReceipt.fenced.complete(null);
        } else if (finalState != null) {
            submitTerminal(finalState);
        }
        // An early OS exit can win before the deploy continuation removes the group. The
        // receipt, conditional on deploy success, already owns its only terminal notification.
        lost.removeIf(
                entry -> {
                    JobProcessMetrics.Terminal receipt = entry.getValue().terminal;
                    if (receipt == null) {
                        return false;
                    }
                    receipt.fenced.complete(null);
                    return true;
                });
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
        // A sibling can reach the master first. Keep the cause of a forced exit on its
        // report as well, rather than losing the writer error behind a generic exit code.
        for (Map.Entry<TaskGroupLocation, Deployment> entry : lost) {
            if (entry.getValue().failureReason != null) {
                reason +=
                        " after failure of "
                                + entry.getKey()
                                + ": "
                                + entry.getValue().failureReason;
                break;
            }
        }
        log.warn("{} with {} active groups", reason, lost.size());
        for (Map.Entry<TaskGroupLocation, Deployment> entry : lost) {
            TaskGroupLocation group = entry.getKey();
            Deployment deployment = entry.getValue();
            TaskExecutionState state =
                    child.draining && deployment.cancelRequested
                            ? new TaskExecutionState(
                                    group, ExecutionState.CANCELED, deployment.executionId)
                            : new TaskExecutionState(
                                    group,
                                    ExecutionState.FAILED,
                                    deployment.failureReason == null
                                            ? reason
                                            : deployment.failureReason,
                                    deployment.executionId);
            // Exit may race with JAR resolution or close the channel during deploy. Never
            // wait here: the synchronous deploy path can itself be waiting for cleanup.
            deployment.result.thenAccept(
                    result -> {
                        if (result.isSuccess()) {
                            submitTerminal(state);
                        }
                    });
        }
    }

    // Called under the registry lock for both admission and eviction across all jobs.
    private boolean ownsMetricGroup(TaskGroupLocation group) {
        Child child = liveChild(group.getJobId());
        return child != null
                && (child.groups.containsKey(group)
                        || child.retained.containsKey(group)
                        || group.equals(child.lastGroup));
    }

    @Override
    public void provideMetrics(
            TaskExecutionService host,
            MetricDescriptor descriptor,
            MetricsCollectionContext context) {
        provideMetrics(descriptor, context);
    }

    public void provideMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        Collection<JobProcessMetrics.Group> snapshot;
        synchronized (this) {
            snapshot = metrics.snapshot(liveChildren().stream().map(child -> child.liveMetrics));
        }
        snapshot.forEach(group -> group.provideMetrics(descriptor, context));
    }

    /** Resolve the current Master on each attempt. Only Backup may invoke the prepared request. */
    static InvocationBuilder prepareMetrics(
            NodeEngineImpl node, Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
        return node.getOperationService()
                .createInvocationBuilder(
                        SeaTunnelServer.SERVICE_NAME,
                        new ReportMetricsOperation(snapshot),
                        node.getMasterAddress())
                .setAsync();
    }

    /** Keep status delivery off IPC, lease and exit threads, including after a refused call ID. */
    private void submitTerminal(TaskExecutionState state) {
        synchronized (this) {
            if (stopped) {
                return;
            }
        }
        try {
            executor.execute(
                    () -> {
                        TaskGroupLocation group = state.getTaskGroupLocation();
                        try {
                            owner.notifyTaskStatusToMaster(group, state);
                        } catch (HazelcastOverloadException refused) {
                            // The invocation could not register. No Future exists for the usual
                            // retry loop.
                            retryTerminal(state, refused);
                            return;
                        }
                        synchronized (this) {
                            if (Objects.equals(
                                    pendingTerminalExecution(group), state.getExecutionId())) {
                                pendingTerminals.remove(group);
                            }
                        }
                    });
        } catch (RejectedExecutionException rejected) {
            retryTerminal(state, rejected);
        }
    }

    private void retryTerminal(TaskExecutionState state, RuntimeException cause) {
        log.warn(
                "Retrying terminal submission for {} execution {}",
                state.getTaskGroupLocation(),
                state.getExecutionId(),
                cause);
        CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS).execute(() -> submitTerminal(state));
    }

    /** One group registry across startup and publication. Only the manager lock mutates it. */
    private static final class Generation {
        private final long jobId;
        private final Map<TaskGroupLocation, Deployment> groups = new HashMap<>();
        private final CompletableFuture<Child> ready = new CompletableFuture<>();
        private final JobProcessLauncher launcher;
        private boolean aborted;
        private boolean launchApproved;
        private Child child;

        private Map<TaskGroupLocation, Deployment> detachGroups() {
            Map<TaskGroupLocation, Deployment> snapshot = new HashMap<>(groups);
            groups.clear();
            return snapshot;
        }

        Generation(long jobId) {
            launcher = new JobProcessLauncher(jobId);
            this.jobId = jobId;
        }
    }

    /** A location may be reused after restore while another pipeline keeps this JVM alive. */
    private static final class Deployment {
        private final long executionId;
        private final OwnershipClaim claim;
        private final CompletableFuture<TaskDeployState> result = new CompletableFuture<>();
        // Guarded by JobProcessManager.this. Neither a later cancel acknowledgement nor a
        // duplicate failure may extend the cleanup window of this deployment.
        private long cleanupStartedAt;
        // Only a periodic send containing this execution can delay its final backup.
        private JobProcessMetrics.Backup periodic;
        // Non-null only after the Worker has accepted the exact execution's terminal state.
        private JobProcessMetrics.Terminal terminal;
        private String failureReason;
        private boolean cancelRequested;
        private boolean dispatched;

        void beginCleanup() {
            if (terminal == null && cleanupStartedAt == 0) {
                cleanupStartedAt = System.nanoTime();
            }
        }

        Deployment(long executionId, OwnershipClaim claim) {
            this.executionId = executionId;
            this.claim = claim;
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
        private final JobProcessMetrics.Live liveMetrics = new JobProcessMetrics.Live();
        private final Generation generation;
        private final Map<TaskGroupLocation, Deployment> groups;
        /** FINISHED task groups kept reachable for late checkpoint callbacks until clean(). */
        private final Map<TaskGroupLocation, OwnershipClaim> retained = new HashMap<>();
        /** True once stop() has been committed for this generation; blocks new attachments. */
        private boolean draining;
        // Even a rejected final deployment (no terminal report) must finish cleanup.
        private TaskGroupLocation lastGroup;
        private Long lastExecutionId;
        private TaskExecutionState finalState;
        // A terminal receipt already has a notifier. Exit only opens its writer fence.
        private JobProcessMetrics.Terminal finalReceipt;
        // Startup ends at the first acknowledged deployment, not at ProcessBuilder.start().
        private long readyAt;
        private final Path leaf;
        private final Process process;
        private volatile boolean stopping;
        private final CompletionStage<Boolean> cleanup;
        private final JobProcessChannel channel;
        // Bound concurrent checkpoint callback fan-out to the channel's reserved checkpoint
        // capacity so bursts wait cleanly instead of failing with channel overload.
        private final Semaphore checkpointCallbacks =
                new Semaphore(JobProcessChannel.RESERVED_CHECKPOINT_PENDING);

        Child(Generation pending) throws IOException {
            this.generation = pending;
            this.groups = pending.groups;
            this.jobId = pending.jobId;
            JobProcessLauncher launcher = pending.launcher;
            SupplierWithException<InputStream, IOException> replies =
                    launcher.launch(
                            config,
                            jobHeapMb(jobId),
                            node.getThisAddress().getPort(),
                            haltMillis,
                            limits,
                            () -> checkLaunchMemory(pending));
            leaf = launcher.leaf;
            process = launcher.process;
            cleanup = launcher.cleanup;
            launchHook.afterLaunch(process);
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
            launchHook.beforeReaderStart(process);
            channel.start(this::handle);
            log.info(
                    "Worker {} launched job {} JVM {}",
                    node.getThisAddress(),
                    jobId,
                    process.pid());
        }

        private boolean awaitCleanup() {
            try {
                return Boolean.TRUE.equals(cleanup.toCompletableFuture().get(3, TimeUnit.SECONDS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException failure) {
                log.warn("Exit observer still owns cleanup for job {}", jobId, failure);
            }
            return false;
        }

        void stop() {
            // Process.destroy() closes stdin, which the child treats as worker loss and
            // handles with halt(). Request a normal exit while keeping the pipe open instead.
            stopping = true;
            try {
                if (process.isAlive()) {
                    try {
                        channel.request("shutdown");
                    } catch (RuntimeException failure) {
                        log.warn("Cannot request shutdown of job JVM {}", jobId, failure);
                        if (process.isAlive()) {
                            process.toHandle().destroyForcibly();
                        }
                    }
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
                boolean clean = awaitCleanup();
                synchronized (JobProcessManager.this) {
                    if (stopped && clean) {
                        jobProcesses.remove(jobId, generation);
                    }
                }
            }
        }

        /** Discard a JVM that never dispatched a deployment, including a failed reader start. */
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
                // The exit observer retains the charge on exceptional completion.
                awaitCleanup();
            }
        }

        // A member can retain a stale view of its own slots during a partition. Ask the
        // coordinator via the worker-level batched ownership RPC, never a local slot cache.
        private Map<OwnershipClaim, Byte> verifyOwned(Set<OwnershipClaim> requested) {
            if (!node.isRunning()) {
                Map<OwnershipClaim, Byte> revoked = new HashMap<>(requested.size());
                for (OwnershipClaim group : requested) {
                    revoked.put(group, CheckTaskGroupOwnershipOperation.REVOKED);
                }
                return revoked;
            }
            if (localMaster && node.getThisAddress().equals(node.getMasterAddress())) {
                Map<OwnershipClaim, Byte> owned = new HashMap<>(requested.size());
                for (OwnershipClaim group : requested) {
                    owned.put(group, CheckTaskGroupOwnershipOperation.OWNED);
                }
                return owned;
            }
            if (requested.isEmpty()) {
                return Map.of();
            }
            CompletableFuture<Map<OwnershipClaim, Byte>> future = ownershipBatcher.check(requested);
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

        private boolean owns(OwnershipClaim group) {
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
            Map<OwnershipClaim, Deployment> active = new HashMap<>();
            Set<OwnershipClaim> retainedCopy = Set.of();
            synchronized (JobProcessManager.this) {
                // A force stop can release a slot before a blocked task exits. Even a
                // colocated master must fence this JVM. FINISHED callbacks need no live slot.
                for (Deployment deployment : groups.values()) {
                    if (deployment.dispatched) {
                        if (!hasAllocation(jobId, deployment)) {
                            return false;
                        }
                        if (deployment.cleanupStartedAt != 0
                                && System.nanoTime() - deployment.cleanupStartedAt
                                        >= CLEANUP_GRACE_NANOS) {
                            // A stuck close must not keep a live slot and renew forever.
                            draining = true;
                            log.warn(
                                    "Revoking job JVM {} lease after cleanup timeout for {} execution {}",
                                    process.pid(),
                                    deployment.claim.getLocation(),
                                    deployment.executionId);
                            return false;
                        }
                        active.put(deployment.claim, deployment);
                    }
                }
                if (localMaster && node.getThisAddress().equals(node.getMasterAddress())) {
                    return true;
                }
                if (active.isEmpty() && !retained.isEmpty()) {
                    retainedCopy = new HashSet<>(retained.values());
                }
            }
            if (!active.isEmpty()) {
                Map<OwnershipClaim, Byte> statuses = verifyOwned(active.keySet());
                boolean retryable = false;
                for (Map.Entry<OwnershipClaim, Deployment> entry : active.entrySet()) {
                    OwnershipClaim group = entry.getKey();
                    byte status =
                            statuses.getOrDefault(group, CheckTaskGroupOwnershipOperation.REVOKED);
                    if (status == CheckTaskGroupOwnershipOperation.OWNED) {
                        continue;
                    }
                    synchronized (JobProcessManager.this) {
                        if (groups.get(group.getLocation()) != entry.getValue()) {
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
                Map<OwnershipClaim, Byte> statuses = verifyOwned(retainedCopy);
                boolean anyRetryable = false;
                for (OwnershipClaim group : retainedCopy) {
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
                synchronized (JobProcessManager.this) {
                    // A new deployment may have replaced the finished claim during the RPC.
                    // A stale revocation must neither stop nor renew its replacement.
                    if (!groups.isEmpty() || !retainedCopy.containsAll(retained.values())) {
                        throw new IllegalStateException(
                                "Process ownership changed during renewal for job " + jobId);
                    }
                }
                // All retained groups are definitively gone on the master; retire orphaned child.
                return false;
            }
            return true;
        }

        /**
         * Accept locally before acknowledging the child. No Master invocation runs on an IPC
         * handler.
         */
        private void acceptTerminal(TaskExecutionState state, JobProcessMetrics.Report report)
                throws IOException {
            TaskGroupLocation group = state.getTaskGroupLocation();
            if (group.getJobId() != jobId || state.getExecutionId() == null) {
                throw new IOException("Invalid task execution for job " + jobId);
            }
            Deployment deployed;
            JobProcessMetrics.Terminal receipt;
            synchronized (JobProcessManager.this) {
                deployed = groups.get(group);
                if (stopped
                        || jobProcesses.get(jobId) != generation
                        || deployed == null
                        || !deployed.dispatched
                        || state.getExecutionId() != deployed.executionId
                        || deployed.terminal != null) {
                    // A late FAILING, duplicate or superseded terminal must not affect reuse.
                    return;
                }
                if (state.getExecutionState() == ExecutionState.FAILING) {
                    deployed.beginCleanup();
                    deployed.failureReason = state.getThrowableMsg();
                    return;
                }
                if (!state.getExecutionState().isEndState()) {
                    throw new IOException("Unexpected non-terminal status for " + group);
                }
                JobProcessMetrics.Group frozen =
                        metrics.seal(
                                liveMetrics,
                                group,
                                report,
                                JobProcessManager.this::ownsMetricGroup);
                receipt = new JobProcessMetrics.Terminal(deployed.periodic, frozen, report == null);
                deployed.terminal = receipt;
                pendingTerminals.put(group, deployed);
                deployed.cleanupStartedAt = 0;
            }
            deployed.result.thenAccept(
                    result -> completeTerminal(deployed, state, receipt, result));
        }

        private void completeTerminal(
                Deployment deployed,
                TaskExecutionState state,
                JobProcessMetrics.Terminal receipt,
                TaskDeployState result) {
            TaskGroupLocation group = state.getTaskGroupLocation();
            if (!result.isSuccess()) {
                synchronized (JobProcessManager.this) {
                    pendingTerminals.remove(group, deployed);
                    metrics.rollback(liveMetrics, group, receipt.sample);
                }
                return;
            }
            metrics.deliver(
                    receipt,
                    group,
                    executor,
                    () -> prepareTerminal(group, receipt.sample),
                    () -> submitTerminal(state));
            try {
                executor.execute(() -> release(this, group, deployed, state));
            } catch (RejectedExecutionException rejected) {
                log.warn("Could not release group {} after terminal receipt", group, rejected);
                channel.close();
            }
        }

        private InvocationBuilder prepareTerminal(
                TaskGroupLocation group, JobProcessMetrics.Group sample) {
            synchronized (JobProcessManager.this) {
                JobProcessMetrics.Live live =
                        jobProcesses.get(jobId) == generation ? liveMetrics : null;
                if (stopped || !metrics.current(live, group, sample)) {
                    return null;
                }
            }
            return prepareMetrics(node, sample.snapshot());
        }

        /** Coalesce remote ticks while keeping the local, execution-checked metrics view fresh. */
        private void acceptPeriodic(
                JobProcessMetrics.Report report,
                Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
                Map<TaskGroupLocation, Long> executions) {
            JobProcessMetrics.Backup backup;
            synchronized (JobProcessManager.this) {
                if (stopped
                        || jobProcesses.get(jobId) != generation
                        || !metrics.publish(
                                liveMetrics,
                                report,
                                JobProcessManager.this::ownsMetricGroup,
                                group -> activeSample(group, executions) != null)) {
                    return;
                }
                backup = liveMetrics.reservePeriodic();
            }
            if (backup == null) {
                return;
            }
            backup.logFailure(jobId);
            backup.send(
                    executor, () -> preparePeriodic(backup, report, snapshot, executions), false);
        }

        private InvocationBuilder preparePeriodic(
                JobProcessMetrics.Backup backup,
                JobProcessMetrics.Report report,
                Map<TaskLocation, SeaTunnelMetricsContext> snapshot,
                Map<TaskGroupLocation, Long> executions) {
            Set<TaskGroupLocation> candidates = report.candidates(snapshot);
            synchronized (JobProcessManager.this) {
                if (stopped || jobProcesses.get(jobId) != generation) {
                    return null;
                }
                // Register only actual members. A late transport reply must not clear an
                // earlier unknown outcome for this deployment.
                for (TaskGroupLocation group : candidates) {
                    Deployment deployed = activeSample(group, executions);
                    if (deployed == null
                            || (deployed.periodic != null && deployed.periodic.uncertain())) {
                        report.exclude(group);
                    } else {
                        deployed.periodic = backup;
                    }
                }
            }
            Map<TaskLocation, SeaTunnelMetricsContext> current = report.forMaster(snapshot);
            return current.isEmpty() ? null : prepareMetrics(node, current);
        }

        private Deployment activeSample(
                TaskGroupLocation location, Map<TaskGroupLocation, Long> executions) {
            Deployment deployment = groups.get(location);
            return deployment != null
                            && deployment.dispatched
                            && deployment.terminal == null
                            && Objects.equals(executions.get(location), deployment.executionId)
                    ? deployment
                    : null;
        }

        /**
         * Handles child-to-parent IPC commands. Rejects any command if this {@link Child} is no
         * longer the current entry in {@link #jobProcesses}. Runs on the lease pool for {@code
         * lease}, control pool for {@code status}, local receipt pool for {@code terminal}, and
         * handler pool for task/metrics/counter RPCs.
         */
        private Object handle(String command, ObjectDataInput data) throws Exception {
            JobProcessMetrics.Report report;
            synchronized (JobProcessManager.this) {
                if (stopped || jobProcesses.get(jobId) != generation) {
                    throw new IOException("Stale job process " + jobId);
                }
                report = "report".equals(command) ? liveMetrics.beginReport() : null;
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
                    return forwardToMember(data);
                case "status":
                    TaskExecutionState state = data.readObject();
                    acceptTerminal(state, null);
                    return null;
                case "event":
                    owner.reportEvent(data.readObject());
                    return null;
                case JobProcessChannel.TERMINAL:
                case "report":
                    receiveMetrics(data, report);
                    return null;
                case "metrics":
                    TaskLocation target = data.readObject();
                    if (target.getJobId() != jobId) {
                        throw new IOException("Invalid metric owner for job " + jobId);
                    }
                    return stores.metricsSnapshotStore()
                            .getOrDefault(target, new SeaTunnelMetricsContext());
                case JobProcessChannel.FINAL_BARRIER:
                case "ended":
                    TaskGroupLocation location = data.readObject();
                    if (location.getJobId() != jobId) {
                        throw new IOException("Invalid task owner for job " + jobId);
                    }
                    SeaTunnelServer server = node.getService(SeaTunnelServer.SERVICE_NAME);
                    if (JobProcessChannel.FINAL_BARRIER.equals(command)) {
                        return server.acceptsFinalBarrier(
                                location, data.readObject(), data.readObject());
                    }
                    return server.taskIsEnded(location);
                default:
                    return counter(command, data);
            }
        }

        private Object forwardToMember(ObjectDataInput data) throws Exception {
            Operation op = data.readObject();
            if (!(op instanceof TracingOperation) || !((TracingOperation) op).targetsJob(jobId)) {
                throw new IOException("Invalid task destination for job " + jobId);
            }
            Address member = data.readObject();
            // A split request can synchronously assign a split whose reader sends an
            // event back to the enumerator. Re-entering Hazelcast for each local hop
            // would pin one generic operation thread per nested call.
            if (node.getThisAddress().equals(member)) {
                return channel.invoke(op, node.getThisAddress()).get(55, TimeUnit.SECONDS);
            }
            return NodeEngineUtil.sendOperationToMemberNode(node, op, member)
                    .get(55, TimeUnit.SECONDS);
        }

        /**
         * Periodic reports reserve their order before decoding. A terminal snapshot is immutable.
         */
        private void receiveMetrics(ObjectDataInput data, JobProcessMetrics.Report report)
                throws Exception {
            Map<TaskLocation, SeaTunnelMetricsContext> snapshot = data.readObject();
            Map<TaskLocation, String> names = data.readObject();
            Map<TaskGroupLocation, Long> executions = data.readObject();
            TaskExecutionState terminal = data.readObject();
            if ((report == null) != (terminal != null)
                    || !names.keySet().equals(snapshot.keySet())
                    || snapshot.keySet().stream()
                            .anyMatch(
                                    key ->
                                            key.getJobId() != jobId
                                                    || !executions.containsKey(
                                                            key.getTaskGroupLocation()))) {
                throw new IOException("Invalid metric owner for job " + jobId);
            }
            if (terminal != null) {
                if (executions.size() != 1
                        || !Objects.equals(
                                executions.get(terminal.getTaskGroupLocation()),
                                terminal.getExecutionId())
                        || !terminal.getExecutionState().isEndState()) {
                    throw new IOException("Invalid terminal metrics for job " + jobId);
                }
                report = JobProcessMetrics.Report.terminal();
                report.group(snapshot, names);
                acceptTerminal(terminal, report);
            } else {
                report.group(snapshot, names);
                acceptPeriodic(report, snapshot, executions);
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
