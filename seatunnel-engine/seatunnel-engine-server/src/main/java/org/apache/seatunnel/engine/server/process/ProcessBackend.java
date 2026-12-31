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
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.execution.ExecutionBackend;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.SlotAdmission;
import org.apache.seatunnel.engine.server.execution.SlotAllocation;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.process.ProcessGeneration.Deployment;
import org.apache.seatunnel.engine.server.process.ProcessGeneration.RetainedExecution;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;
import org.apache.seatunnel.engine.server.process.launcher.ProcessLauncher;
import org.apache.seatunnel.engine.server.process.lease.JobProcessLease;
import org.apache.seatunnel.engine.server.process.lease.OwnershipClient;
import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;
import org.apache.seatunnel.engine.server.process.resource.WorkerLoadProtection;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.core.HazelcastOverloadException;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.spi.impl.NodeEngineImpl;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Manages at most one live child JVM per job on this worker. Only this parent side owns a Hazelcast
 * {@link NodeEngineImpl}.
 *
 * <p>Locking and capacity invariants (all guarded by {@code synchronized (this)}):
 *
 * <ul>
 *   <li>Each entry in {@link #admission} owns the same group registry from launch to exit. Capacity
 *       includes distinct jobs with granted slots, pending launches and processes awaiting cleanup.
 *   <li>Blocking launch work (cgroup preparation, OS process start, pipe bootstrap, settings write,
 *       and launch-failure cleanup) always runs outside {@code synchronized (this)} so slow startup
 *       of one job never stalls lease renewals of unrelated jobs.
 *   <li>{@link JobProcess#groups} tracks actively executing or deploying task groups; {@link
 *       JobProcess#retained} tracks {@code FINISHED} task groups kept reachable for late checkpoint
 *       callbacks until {@link #clean(TaskGroupLocation, long)} arrives or lease ownership is
 *       revoked.
 *   <li>{@link #metrics} retains worker counters across JVM exit independently of checkpoint
 *       ownership. Cleaning or replacing a task group clears both live and final counters.
 * </ul>
 */
@Slf4j
public final class ProcessBackend implements ExecutionBackend, SlotAdmission {

    @FunctionalInterface
    interface LaunchHook {
        void beforeLaunch(long jobId) throws IOException;

        default void afterLaunch(Process process) throws IOException {}

        default void beforeReaderStart(Process process) {}
    }

    private final ProcessAdmission admission;
    // A local receipt outlives the child. Recovery must still find it until the Master responds.
    private final Map<TaskGroupLocation, Deployment> pendingTerminals = new HashMap<>();
    // A failed rmdir must keep the reservation, but an empty leaf cannot run a task.
    // Only generations whose OS exit observer failed need a heartbeat fallback.
    private final Set<ProcessGeneration> unconfirmedExits = new HashSet<>();
    private final JobProcessMetrics metrics = new JobProcessMetrics();
    private final ProcessEndpoint endpoint;

    private final WorkerLoadProtection protection;
    private final ProcessCapacity capacity;
    private final TaskExecutionService owner;
    private final NodeEngineImpl node;
    private final EngineStateStores stores;
    private final EngineConfig config;
    private final Executor executor;
    private final JobProcessCgroup limits;
    // A slow ownership check can block writes but must not consume the entire recovery window.
    private final long leaseMillis;
    // Passed to JobProcessRunner. Even a frozen worker cannot keep a child alive past this
    // interval without a confirmed renewal. Never exceed half the membership timeout.
    private final long haltMillis;
    private final LaunchHook launchHook;
    /** Guarded by {@code this}: set on {@link #close()} to block new deployments and launches. */
    private boolean stopped;

    public ProcessBackend(
            TaskExecutionService owner,
            EngineConfig config,
            EngineStateStores stores,
            Executor executor,
            JobProcessCgroup limits) {
        this(owner, config, stores, executor, limits, jobId -> {});
    }

    ProcessBackend(
            TaskExecutionService owner,
            EngineConfig config,
            EngineStateStores stores,
            Executor executor,
            JobProcessCgroup limits,
            LaunchHook launchHook) {
        this.limits = limits;
        int processLimit = WorkerLoadProtection.capacity(config);
        this.admission =
                new ProcessAdmission(
                        Runtime.getRuntime().maxMemory(),
                        processLimit,
                        (long) config.jobProcessHeapLimitMb() << 20);
        this.protection = new WorkerLoadProtection(config, this);
        capacity = new ProcessCapacity(config, limits, admission, protection, processLimit);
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
        ProcessReports reports = new ProcessReports(this, metrics, node, executor);
        endpoint = new ProcessEndpoint(this, reports, node, owner, stores, leaseMillis);
    }

    /** Sample outside the registry monitor. Never perform filesystem IO on the renewal path. */
    @Override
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
    @Override
    public SystemLoadInfo heartbeatLoad(Supplier<SystemLoadInfo> localLoad) {
        return config.isWorkerLoadEnabled() ? protection.systemLoad() : localLoad.get();
    }

    private void retryUnconfirmedExits() {
        List<ProcessGeneration> pending;
        synchronized (this) {
            if (unconfirmedExits.isEmpty()) {
                return;
            }
            pending = List.copyOf(unconfirmedExits);
        }
        for (ProcessGeneration generation : pending) {
            Process process = generation.driver.process();
            if (process != null && process.isAlive()) {
                continue;
            }
            synchronized (this) {
                if (!unconfirmedExits.remove(generation)) {
                    continue;
                }
            }
            // OS death is now certain. A delegated leaf still needs its own cleanup.
            observeExit(generation, generation.driver.leaf() == null, null);
        }
    }

    private void retryCleanup() {
        Map<Long, Path> pending;
        synchronized (this) {
            pending = admission.pendingCleanup();
        }
        pending.forEach(
                (jobId, leaf) -> {
                    if (!JobProcessCgroup.isEmpty(leaf)) {
                        return;
                    }
                    JobProcess child;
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
                            admission.cleaned(jobId, leaf);
                        }
                    } catch (IOException busy) {
                        log.debug("Job cgroup is still busy: {}", leaf, busy);
                    }
                });
    }

    private Map<Long, Path> liveLeaves() {
        Map<Long, Path> leaves = new HashMap<>();
        synchronized (this) {
            for (ProcessGeneration generation : admission.generations()) {
                JobProcess child = generation.child;
                if (child != null && child.leaf != null) {
                    leaves.put(generation.jobId, child.leaf);
                }
            }
        }
        return leaves;
    }

    /**
     * Reserve once for all slots of a local job, including parallel requests between heartbeats.
     */
    @Override
    public synchronized boolean reserve(long jobId, JobRunIdentity run, String sequence) {
        if (owns(jobId, run, sequence)) {
            return true;
        }
        if (!admission.canJoin(jobId, run)
                || capacity.pressure(stopped) != null
                || capacity.refusal(jobId) != null) {
            capacity.rejectSlot();
            return false;
        }
        admission.reserve(jobId, run, sequence);
        return true;
    }

    @Override
    public synchronized boolean owns(long jobId, JobRunIdentity run, String sequence) {
        return !stopped && admission.owns(jobId, run, sequence);
    }

    /** Release only the matching allocation. Process exit has an independent lifetime. */
    @Override
    public synchronized void releaseSlot(long jobId, JobRunIdentity run, String sequence) {
        admission.release(jobId, run, sequence);
    }

    // Cancellation revokes execution immediately. Keep the JVM alive for close() until
    // the slot is released. Direct deployments have no slot.
    boolean hasAllocation(long jobId, Deployment deployment) {
        return deployment.allocation == null
                || admission.allocated(jobId, deployment.allocation.sequence());
    }

    boolean canExecute(long jobId, Deployment deployment) {
        return !deployment.cancelRequested
                && hasAllocation(jobId, deployment)
                && (deployment.allocation == null
                        || deployment.allocation.admit(
                                deployment.claim.getLocation(), deployment.executionId));
    }

    @Override
    public synchronized void describe(WorkerProfile profile) {
        capacity.describe(profile, node.getLocalMember().getUuid().toString(), stopped);
    }

    /**
     * Reserves a task group once per location using two-phase child startup. Duplicate deploys and
     * concurrent cancels observe the same {@link Deployment#result}. Blocking process creation and
     * cgroup preparation run outside {@code synchronized (this)} so unrelated jobs can renew their
     * leases unimpeded.
     */
    public TaskDeployState deploy(TaskGroupImmutableInformation info) {
        return deploy(info, null);
    }

    /**
     * Local and remote slot deployments supply their allocation sequence. Direct callers without a
     * slot must still pass the same process limits.
     */
    @Override
    public TaskDeployState deploy(TaskGroupImmutableInformation info, SlotAllocation allocation) {
        String sequence = allocation == null ? null : allocation.sequence();
        TaskGroupLocation location = info.getTaskGroupLocation();
        long jobId = info.getJobId();
        Deployment deployment;
        JobProcess child;
        ProcessGeneration pending;
        boolean launcher;
        Deployment previous;

        synchronized (this) {
            if (stopped
                    || admission.hasCleanup(jobId)
                    || location.getJobId() != jobId
                    || (allocation != null
                            && (!admission.allocated(jobId, sequence)
                                    || !allocation.admit(location, info.getExecutionId())))) {
                return TaskDeployState.failed(
                        new IllegalStateException("Cannot deploy " + location));
            }
            // A new Master can replay DEPLOYING after the child finished and was released.
            Deployment ending = pendingTerminals.get(location);
            if (ending != null
                    && ending.executionId == info.getExecutionId()
                    && !active(location)
                    && ending.result.isDone()) {
                return Objects.equals(ending.claim.getSequence(), sequence)
                        ? ending.result.getNow(null)
                        : TaskDeployState.failed(
                                new IllegalStateException("Another grant owns " + location));
            }
            pending = admission.generation(jobId);
            launcher = pending == null;
            if (launcher) {
                // An accepted slot already passed admission. Direct deployments still need it.
                if (admission.slotCount(jobId) == 0) {
                    String reason = capacity.pressure(stopped);
                    if (reason == null) {
                        reason = capacity.refusal(jobId);
                    }
                    if (reason != null) {
                        return TaskDeployState.failed(
                                new IllegalStateException(
                                        "Worker " + reason + " reached for " + location));
                    }
                }
                pending = admission.beginLaunch(jobId);
            }
            deployment =
                    new Deployment(
                            info.getExecutionId(),
                            allocation,
                            new OwnershipClaim(
                                    location,
                                    sequence,
                                    info.getExecutionId(),
                                    pending.run,
                                    pending.run == null ? null : node.getLocalMember().getUuid(),
                                    false));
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
            ProcessGeneration pending,
            TaskGroupLocation location,
            Deployment deployment,
            TaskGroupImmutableInformation info) {
        JobProcess launched = null;
        boolean published;
        try {
            launchHook.beforeLaunch(pending.jobId);
            OwnershipClient ownership =
                    new OwnershipClient(
                            node,
                            pending.jobId,
                            pending.run == null,
                            node.getThisAddress().equals(node.getMasterAddress())
                                    && config.getClusterRole() != EngineConfig.ClusterRole.WORKER,
                            leaseMillis);
            ProcessLauncher launcher = pending.driver;
            SupplierWithException<InputStream, IOException> replies =
                    launcher.launch(
                            config,
                            jobHeapMb(pending),
                            node.getThisAddress().getPort(),
                            haltMillis,
                            limits,
                            () -> checkLaunchMemory(pending));
            launchHook.afterLaunch(launcher.process());
            launched =
                    new JobProcess(
                            pending,
                            (InternalSerializationService) node.getSerializationService(),
                            replies,
                            ownership);
            launchHook.beforeReaderStart(launched.process);
            JobProcess process = launched;
            launched.start(
                    node.getThisAddress(),
                    (command, data) -> endpoint.handle(process, command, data));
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
    private synchronized boolean publish(ProcessGeneration pending, JobProcess launched)
            throws IOException {
        if (stopped || admission.generation(pending.jobId) != pending || pending.aborted) {
            throw new IOException(
                    "Job process manager stopped during launch for job " + pending.jobId);
        }
        if (!pending.groups.isEmpty()
                && pending.groups.values().stream().allMatch(d -> d.cancelRequested)) {
            pending.aborted = true;
            return false;
        }
        if (!pending.groups.isEmpty()
                && pending.groups.values().stream().noneMatch(d -> canExecute(pending.jobId, d))) {
            throw new IOException(
                    "All slot allocations closed during launch for job " + pending.jobId);
        }
        admission.confirm(pending, launched.channel.maxFrameBytes());
        pending.child = launched;
        launched.cleanup.whenCompleteAsync(
                (clean, error) -> observeExit(pending, clean, error), executor);
        return true;
    }

    /** Resolve every waiter before terminal delivery. A null failure means all groups canceled. */
    private TaskDeployState abortLaunch(
            ProcessGeneration pending, JobProcess child, Throwable failure) {
        Map<TaskGroupLocation, Deployment> groups;
        synchronized (this) {
            pending.aborted = true;
            groups = pending.detachGroups();
        }
        try {
            if (child == null) {
                pending.driver.abort();
            } else {
                child.generation.driver.release(child.channel, false);
            }
        } catch (RuntimeException | Error cleanupFailure) {
            if (failure != null) {
                failure.addSuppressed(cleanupFailure);
            }
            log.error("Failed to stop unpublished job JVM {}", pending.jobId, cleanupFailure);
        } finally {
            pending.driver
                    .cleanup()
                    .whenComplete((clean, error) -> observeExit(pending, clean, error));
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
    private int jobHeapMb(ProcessGeneration launch) {
        long jobId = launch.jobId;
        JobInfo job =
                node.getHazelcastInstance()
                        .<Long, JobInfo>getMap(Constant.IMAP_RUNNING_JOB_INFO)
                        .get(jobId);
        launch.verifyRegistration(job);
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

    private void checkLaunchMemory(ProcessGeneration pending) throws IOException {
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
            for (ProcessGeneration other : admission.generations()) {
                if (other.child != null || other.launchApproved) {
                    committed++;
                }
            }
            if (stopped
                    || pending.aborted
                    || admission.generation(pending.jobId) != pending
                    || admission.hasCleanup()
                    || !capacity.hasMemoryForLaunch(committed)) {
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
    private void observeExit(ProcessGeneration generation, Boolean clean, Throwable failure) {
        JobProcess child = generation.child;
        if (!Boolean.TRUE.equals(clean)) {
            Path leaf = generation.driver.leaf();
            Process process = generation.driver.process();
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
                admission.retainCleanup(generation, leaf);
            }
            if (child != null && !JobProcessCgroup.isEmpty(leaf)) {
                return;
            }
        }
        if (child != null) {
            exited(child);
        } else {
            synchronized (this) {
                admission.retired(generation);
            }
        }
    }

    /** Joins an in-flight startup for a sibling group of the same job outside the manager lock. */
    private TaskDeployState awaitLaunchAndDeploy(
            ProcessGeneration pending,
            TaskGroupLocation location,
            Deployment deployment,
            TaskGroupImmutableInformation info) {
        JobProcess child;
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
            JobProcess child,
            TaskGroupLocation location,
            Deployment deployment,
            TaskGroupImmutableInformation info) {
        // Resolve local paths only after publishing the reservation, outside the registry lock.
        // A repeated deploy must share both the lookup and the original execution ID.
        TaskGroupImmutableInformation local;
        try {
            local = resolveJars(info);
            if (!child.ownership.owns(deployment.claim)) {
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
                    || admission.generation(child.jobId) != child.generation
                    || child.draining
                    || !child.process.isAlive()) {
                TaskDeployState failed =
                        TaskDeployState.failed(
                                new IOException(
                                        "Job process stopped before dispatch for " + location));
                deployment.result.complete(failed);
                return failed;
            }
            deployment.dispatched = canExecute(child.jobId, deployment);
            released = !deployment.cancelRequested && !deployment.dispatched;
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
            result =
                    child.channel
                            .<TaskDeployState>request("deploy", child.generation.session, local)
                            .join();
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
    public boolean isGroupActive(TaskGroupLocation location) {
        return active(location);
    }

    /** Read both states under one lock so release and redeployment cannot split the probe. */
    public Object probeExecution(TaskGroupLocation location) {
        return probeExecution(location, null);
    }

    public synchronized Object probeExecution(TaskGroupLocation location, Long expectedId) {
        ProcessGeneration generation = admission.generation(location.getJobId());
        if (generation != null) {
            Deployment active = generation.groups.get(location);
            if (active != null) {
                return expectedId == null || active.executionId == expectedId;
            }
            JobProcess child = generation.child;
            if (child != null && location.equals(child.lastGroup)) {
                return expectedId == null || expectedId.equals(child.lastExecutionId);
            }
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
        ProcessGeneration generation = admission.generation(location.getJobId());
        return generation != null
                && (generation.groups.containsKey(location)
                        || (generation.child != null
                                && location.equals(generation.child.lastGroup)));
    }

    public void invoke(TaskLocation target, TracingOperation operation) {
        JobProcess child = lookup(target.getTaskGroupLocation());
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
        child.commands.invoke(operation, operation.getCallerAddress()).join();
    }

    public void cancel(TaskGroupLocation location) {
        cancel(location, null);
    }

    /** Never send a cancel ahead of a deploy, or redirect it to a replacement child. */
    @Override
    public void cancel(TaskGroupLocation location, Long expectedId) {
        JobProcess child;
        Deployment deployment;
        synchronized (this) {
            ProcessGeneration generation = admission.generation(location.getJobId());
            if (generation == null) {
                return;
            }
            child = generation.child;
            deployment = generation.groups.get(location);
            if (deployment == null) {
                if (child != null
                        && location.equals(child.lastGroup)
                        && (expectedId == null || expectedId.equals(child.lastExecutionId))
                        && child.finalState == null
                        && child.finalReceipt == null) {
                    // Deployment was rejected, but the master saw an active group during cleanup.
                    child.finalState =
                            new TaskExecutionState(
                                    location, ExecutionState.CANCELED, child.lastExecutionId);
                }
                return;
            }
            if ((expectedId != null && deployment.executionId != expectedId)
                    || deployment.cancelRequested
                    || deployment.terminal != null) {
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
                    child.commands
                            .sendControl("cancel", location, deployment.executionId)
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
    /** Keep the Hazelcast operation thread free while the last child drains. */
    @Override
    public CompletableFuture<Void> cleanAsync(TaskGroupLocation location, long executionId) {
        return CompletableFuture.runAsync(() -> clean(location, executionId), executor);
    }

    public void clean(TaskGroupLocation location, long executionId) {
        JobProcess child;
        synchronized (this) {
            ProcessGeneration generation = admission.generation(location.getJobId());
            Deployment active = generation == null ? null : generation.groups.get(location);
            if (active != null && active.executionId == executionId) {
                throw new IllegalStateException("Cleanup before execution stopped: " + executionId);
            }
            child = lookup(location);
            if (child == null) {
                metrics.removeExecution(location, executionId, null);
                return;
            }
            if (child.draining) {
                throw new IllegalStateException("Process still draining for " + location);
            }
        }

        // The child can still hold a failed, canceled or superseded context even when the
        // parent no longer permits callbacks. Only the child can acknowledge its removal.
        child.channel.request("clean", location, executionId).join();
        synchronized (this) {
            if (child != lookup(location)) {
                metrics.removeExecution(location, executionId, null);
                return;
            }
            metrics.removeExecution(location, executionId, child.liveMetrics);
            RetainedExecution target = child.retained.get(location);
            if (target != null && target.executionId == executionId) {
                child.retained.remove(location);
            }
            if (child.draining || !child.groups.isEmpty() || !child.retained.isEmpty()) {
                return;
            }
            child.draining = true;
        }
        stop(child);
    }

    @Override
    public void close() {
        List<JobProcess> remaining;
        synchronized (this) {
            stopped = true;
            pendingTerminals.clear();
            // Keep ownership visible to concurrent probes until each exit is confirmed.
            remaining = liveChildren();
        }
        Throwable first = null;
        for (JobProcess child : remaining) {
            try {
                stop(child);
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

    private void stop(JobProcess child) {
        if (child.generation.driver.release(child.channel, true)) {
            // The coordinator executor may stop before the exit notification is delivered.
            synchronized (this) {
                if (stopped) {
                    admission.retired(child.generation);
                }
            }
        }
    }

    boolean isStopped() {
        return stopped;
    }

    boolean isCurrent(ProcessGeneration generation) {
        return !stopped && ownsGeneration(generation);
    }

    boolean ownsGeneration(ProcessGeneration generation) {
        return admission.generation(generation.jobId) == generation;
    }

    void recordSlowLease(long time) {
        capacity.recordSlowLease(time);
    }

    void rememberTerminal(TaskGroupLocation group, Deployment deployment) {
        pendingTerminals.put(group, deployment);
    }

    void discardTerminal(TaskGroupLocation group, Deployment deployment) {
        pendingTerminals.remove(group, deployment);
    }

    private synchronized JobProcess lookup(TaskGroupLocation location) {
        return liveChild(location.getJobId());
    }

    private JobProcess liveChild(long jobId) {
        ProcessGeneration generation = admission.generation(jobId);
        return generation == null ? null : generation.child;
    }

    private List<JobProcess> liveChildren() {
        List<JobProcess> result = new ArrayList<>();
        for (ProcessGeneration generation : admission.generations()) {
            if (generation.child != null) {
                result.add(generation.child);
            }
        }
        return result;
    }

    /**
     * Transitions one active {@link Deployment} out of {@link JobProcess#groups}.
     *
     * <p>Terminal transition contract:
     *
     * <ul>
     *   <li>A {@code FINISHED} group moves into {@link JobProcess#retained} and keeps the child JVM
     *       reachable for late checkpoint completion/end callbacks (for example, idle-closed CDC
     *       readers or master-takeover replay) until {@link #clean(TaskGroupLocation, long)}
     *       arrives or lease ownership is revoked.
     *   <li>A {@code FAILED}, {@code CANCELED}, or rejected deployment stops and fences the child
     *       before notifying the master whenever no active groups or other-pipeline retained groups
     *       remain.
     *   <li>A callback from an older process generation never mutates a replacement child.
     * </ul>
     */
    void release(
            JobProcess child,
            TaskGroupLocation group,
            Deployment deployment,
            TaskExecutionState terminal) {
        boolean stopChild = false;
        boolean rejected = terminal == null;
        synchronized (this) {
            if (stopped
                    || admission.generation(child.jobId) != child.generation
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
                child.retained.put(group, new RetainedExecution(deployment));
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
            stop(child);
        } else if (!rejected && deployment.terminal != null) {
            deployment.terminal.fenced.complete(null);
        } else if (terminal != null) {
            submitTerminal(terminal);
        }
    }

    /**
     * Runs after OS exit once the managed group is empty, even if its directory is still busy.
     * Removes {@code child} from {@link #admission}, delivers {@link JobProcess#finalState} if
     * present, and asynchronously reports {@code FAILED} (carrying each group's {@code
     * executionId}) only for active deployments that did not already return a synchronous deploy
     * failure. Retained {@code FINISHED} groups are never reported as failed.
     */
    private void exited(JobProcess child) {
        List<Map.Entry<TaskGroupLocation, Deployment>> lost;
        TaskExecutionState finalState;
        synchronized (this) {
            if (!admission.retired(child.generation) || stopped) {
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
    boolean ownsMetricGroup(TaskGroupLocation group) {
        JobProcess child = liveChild(group.getJobId());
        return child != null
                && (child.groups.containsKey(group)
                        || child.retained.containsKey(group)
                        || group.equals(child.lastGroup));
    }

    public void provideMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        Collection<JobProcessMetrics.Group> snapshot;
        synchronized (this) {
            snapshot = metrics.snapshot(liveChildren().stream().map(child -> child.liveMetrics));
        }
        snapshot.forEach(group -> group.provideMetrics(descriptor, context));
    }

    /** Resolve the current Master on each attempt. Only Backup may invoke the prepared request. */
    void submitTerminal(TaskExecutionState state) {
        synchronized (this) {
            if (stopped) {
                return;
            }
        }
        try {
            executor.execute(
                    () -> {
                        TaskGroupLocation group = state.getTaskGroupLocation();
                        boolean retrying = false;
                        try {
                            owner.notifyTaskStatusToMaster(group, state);
                        } catch (HazelcastOverloadException refused) {
                            // The invocation could not register. No Future exists for the usual
                            // retry loop.
                            retrying = true;
                            retryTerminal(state, refused);
                        } finally {
                            if (!retrying) {
                                synchronized (this) {
                                    if (Objects.equals(
                                            pendingTerminalExecution(group),
                                            state.getExecutionId())) {
                                        pendingTerminals.remove(group);
                                    }
                                }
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
}
