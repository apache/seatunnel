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
import org.apache.seatunnel.engine.server.execution.ExecutionSnapshot;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.SlotAdmission;
import org.apache.seatunnel.engine.server.execution.SlotAllocation;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.process.JobProcessGeneration.Deployment;
import org.apache.seatunnel.engine.server.process.JobProcessGeneration.RetainedExecution;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;
import org.apache.seatunnel.engine.server.process.launcher.JobProcessDirectory;
import org.apache.seatunnel.engine.server.process.launcher.JobProcessLauncher;
import org.apache.seatunnel.engine.server.process.lease.JobProcessLease;
import org.apache.seatunnel.engine.server.process.lease.OwnershipClient;
import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;
import org.apache.seatunnel.engine.server.process.resource.WorkerLoadProtection;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;

import com.hazelcast.cluster.Address;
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
 *   <li>Each entry in {@link #registry} owns the same group registry from launch to exit. Capacity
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
public final class JobProcessBackend implements ExecutionBackend, SlotAdmission {

    @FunctionalInterface
    interface LaunchHook {
        void beforeLaunch(long jobId) throws IOException;

        default void afterLaunch(Process process) throws IOException {}

        default void beforeReaderStart(Process process) {}
    }

    private final JobProcessRegistry registry;
    private final JobProcessDirectory directory;
    private final JobProcessReportHandler reports;
    // A failed rmdir must keep the reservation, but an empty leaf cannot run a task.
    // Only generations whose OS exit observer failed need a heartbeat fallback.
    private final Set<JobProcessGeneration> unconfirmedExits = new HashSet<>();
    private final JobProcessMetrics metrics = new JobProcessMetrics();
    private final JobProcessRequestHandler endpoint;

    private final WorkerLoadProtection protection;
    private final JobProcessCapacity capacity;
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

    public JobProcessBackend(
            TaskExecutionService owner,
            EngineConfig config,
            EngineStateStores stores,
            Executor executor,
            JobProcessCgroup limits) {
        this(owner, config, stores, executor, limits, jobId -> {});
    }

    JobProcessBackend(
            TaskExecutionService owner,
            EngineConfig config,
            EngineStateStores stores,
            Executor executor,
            JobProcessCgroup limits,
            LaunchHook launchHook) {
        this.limits = limits;
        int processLimit = WorkerLoadProtection.capacity(config);
        this.registry =
                new JobProcessRegistry(
                        Runtime.getRuntime().maxMemory(),
                        processLimit,
                        config.getJobProcessHeapMb());
        this.protection = new WorkerLoadProtection(config, this);
        this.owner = owner;
        this.node = owner.getNodeEngine();
        Address address = node.getThisAddress();
        directory =
                JobProcessDirectory.forWorker(
                        address.getHost(),
                        address.getPort(),
                        System.getProperties(),
                        limits == null ? null : Path.of(config.getJobProcessCgroupRoot()));
        capacity =
                new JobProcessCapacity(
                        config, limits, registry, protection, processLimit, directory);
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
        reports = new JobProcessReportHandler(this, metrics, owner, executor);
        endpoint = new JobProcessRequestHandler(this, reports, node, owner, stores, leaseMillis);
    }

    /** Sample outside the registry monitor. Never perform filesystem IO on the renewal path. */
    @Override
    public void sampleLoad() {
        retryUnconfirmedExits();
        directory.recheck();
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
        List<JobProcessGeneration> pending;
        synchronized (this) {
            if (unconfirmedExits.isEmpty()) {
                return;
            }
            pending = List.copyOf(unconfirmedExits);
        }
        for (JobProcessGeneration generation : pending) {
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
            pending = registry.pendingCleanup();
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
                            registry.cleaned(jobId, leaf);
                        }
                    } catch (IOException busy) {
                        log.debug("Job cgroup is still busy: {}", leaf, busy);
                    }
                });
    }

    private Map<Long, Path> liveLeaves() {
        Map<Long, Path> leaves = new HashMap<>();
        synchronized (this) {
            for (JobProcessGeneration generation : registry.generations()) {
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
    public synchronized boolean reserve(
            long jobId, JobRunIdentity run, String sequence, Integer requestedHeapMb) {
        int heapMb = requestedHeapMb == null ? config.getJobProcessHeapMb() : requestedHeapMb;
        if (stopped
                || heapMb <= 0
                || heapMb > config.jobProcessHeapLimitMb()
                || !registry.matches(jobId, run, heapMb)) {
            capacity.rejectSlot();
            return false;
        }
        if (registry.allocated(jobId, sequence)) {
            return true;
        }
        try {
            if (capacity.pressure(false) == null && capacity.refusal(jobId, heapMb) == null) {
                registry.reserve(jobId, run, sequence, heapMb);
                return true;
            }
        } catch (IllegalArgumentException insufficientHeap) {
            log.warn(
                    "Cannot reserve {} MiB for job {}: {}",
                    heapMb,
                    jobId,
                    insufficientHeap.getMessage());
        }
        capacity.rejectSlot();
        return false;
    }

    @Override
    public long leaseHardLimitMillis() {
        return haltMillis;
    }

    @Override
    public synchronized boolean owns(long jobId, JobRunIdentity run, String sequence) {
        return !stopped && registry.owns(jobId, run, sequence);
    }

    /** Release only the matching allocation. Process exit has an independent lifetime. */
    @Override
    public void releaseSlot(long jobId, JobRunIdentity run, String sequence) {
        JobProcess child;
        synchronized (this) {
            if (!registry.owns(jobId, run, sequence)) {
                return;
            }
            registry.release(jobId, run, sequence);
            child = liveChild(jobId);
            if (child == null || !beginIdleStop(child)) {
                return;
            }
        }
        // Slot release may be called under the slot lock. Never wait for process exit here.
        try {
            executor.execute(() -> stop(child));
        } catch (RejectedExecutionException shuttingDown) {
            child.channel.close();
        }
    }

    private boolean beginIdleStop(JobProcess child) {
        if (child.generation.stopping()
                || !child.groups.isEmpty()
                || !child.retained.isEmpty()
                || registry.awaitingDeployment(child.jobId)) {
            return false;
        }
        child.generation.stop();
        return true;
    }

    // Cancellation revokes execution immediately. Keep the JVM alive for close() until
    // the slot is released. Direct deployments have no slot.
    boolean hasAllocation(long jobId, Deployment deployment) {
        return deployment.allocation == null
                || registry.allocated(jobId, deployment.allocation.sequence());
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
        JobProcessGeneration pending;
        boolean launcher;
        Deployment previous;

        synchronized (this) {
            if (stopped
                    || registry.hasCleanup(jobId)
                    || location.getJobId() != jobId
                    || (allocation == null && !registry.canJoin(jobId, null))
                    || (allocation != null
                            && (!registry.allocated(jobId, sequence)
                                    || !allocation.admit(location, info.getExecutionId())))) {
                return TaskDeployState.failed(
                        new IllegalStateException("Cannot deploy " + location));
            }
            // A new Master can replay DEPLOYING after the child finished and was released.
            Deployment ending = reports.pending(location, info.getExecutionId());
            if (ending != null && ending.result.isDone()) {
                // A closed attempt may still owe the canceling Master its terminal.
                // That receipt must never acknowledge a new deployment as running.
                if (ending.cancelRequested) {
                    return TaskDeployState.failed(
                            new IllegalStateException("Canceled deployment for " + location));
                }
                return Objects.equals(ending.claim.getSequence(), sequence)
                        ? ending.result.getNow(null)
                        : TaskDeployState.failed(
                                new IllegalStateException("Another grant owns " + location));
            }
            pending = registry.generation(jobId);
            launcher = pending == null;
            if (launcher) {
                // An accepted slot already passed admission. Direct deployments still need it.
                if (registry.slotCount(jobId) == 0) {
                    String reason = capacity.pressure(stopped);
                    if (reason == null) {
                        reason = capacity.refusal(jobId, config.getJobProcessHeapMb());
                    }
                    if (reason != null) {
                        return TaskDeployState.failed(
                                new IllegalStateException(
                                        "Worker " + reason + " reached for " + location));
                    }
                }
                pending = registry.beginLaunch(jobId);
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
            if (pending.stopping() || (child != null && !child.process.isAlive())) {
                return TaskDeployState.failed(
                        new IllegalStateException("Previous process is exiting for " + location));
            }
            RetainedExecution retained = child == null ? null : child.retained.get(location);
            if (retained != null && retained.executionId == deployment.executionId) {
                return Objects.equals(retained.claim.getSequence(), sequence)
                        ? TaskDeployState.success()
                        : TaskDeployState.failed(
                                new IllegalStateException("Another grant owns " + location));
            }
            previous = pending.groups.get(location);
            if (previous == null) {
                if (registry.consumed(jobId, sequence)
                        || pending.groups.values().stream().anyMatch(group -> group.awaitingReply)
                        || !reports.reserve(location, deployment)) {
                    if (launcher) {
                        // This generation never started. There is no process to wait for.
                        registry.retired(pending);
                    }
                    return TaskDeployState.failed(
                            new IllegalStateException(
                                    "Closed assignment or pending outcome prevents deployment of "
                                            + location));
                }
                pending.groups.put(location, deployment);
                registry.consume(jobId, sequence);
            }
        }

        if (previous != null) {
            // A retry at the same location can overlap cancellation of the old attempt.
            if (previous.executionId != deployment.executionId
                    || !Objects.equals(previous.claim.getSequence(), sequence)) {
                return TaskDeployState.failed(
                        new IllegalStateException("Another deployment still owns " + location));
            }
            return previous.result.getNow(TaskDeployState.pending());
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
            JobProcessGeneration pending,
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
            JobProcessLauncher launcher = pending.driver;
            SupplierWithException<InputStream, IOException> replies =
                    launcher.launch(
                            config,
                            jobHeapMb(pending),
                            node.getThisAddress().getPort(),
                            haltMillis,
                            limits,
                            directory,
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
    private synchronized boolean publish(JobProcessGeneration pending, JobProcess launched)
            throws IOException {
        if (stopped
                || registry.generation(pending.jobId) != pending
                || pending.stopping()
                || !launched.process.isAlive()) {
            throw new IOException(
                    "Job process manager stopped during launch for job " + pending.jobId);
        }
        if (!pending.groups.isEmpty()
                && pending.groups.values().stream().allMatch(d -> d.cancelRequested)) {
            pending.stop();
            return false;
        }
        if (!pending.groups.isEmpty()
                && pending.groups.values().stream().noneMatch(d -> canExecute(pending.jobId, d))) {
            throw new IOException(
                    "All slot allocations closed during launch for job " + pending.jobId);
        }
        registry.confirm(pending, launched.channel.maxFrameBytes());
        pending.publish(launched);
        launched.cleanup.whenCompleteAsync(
                (clean, error) -> observeExit(pending, clean, error), executor);
        return true;
    }

    /** Resolve every waiter before terminal delivery. A null failure means all groups canceled. */
    private TaskDeployState abortLaunch(
            JobProcessGeneration pending, JobProcess child, Throwable failure) {
        Map<TaskGroupLocation, Deployment> groups;
        synchronized (this) {
            pending.stop();
            groups = pending.detachGroups();
            groups.forEach(
                    (location, deployment) -> {
                        if (deployment.cancelRequested) {
                            deployment.reporting = true;
                        } else {
                            reports.forget(location, deployment);
                        }
                    });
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
                        reports.submitTerminal(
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
    private int jobHeapMb(JobProcessGeneration launch) {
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
        int declared = jobHeapMb(config, info.getJobConfig().getEnvOptions());
        if (launch.run != null && declared != launch.heapMb) {
            throw new IllegalStateException(
                    "Reserved heap differs from job configuration for " + launch.session);
        }
        return declared;
    }

    static int jobHeapMb(EngineConfig config, Map<String, Object> options) {
        String key = EnvCommonOptions.JOB_PROCESS_HEAP_MB.key();
        if (options == null || !options.containsKey(key)) {
            return config.getJobProcessHeapMb();
        }
        int requested;
        try {
            requested = Integer.parseInt(String.valueOf(options.get(key)).trim());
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

    private void checkLaunchMemory(JobProcessGeneration pending) throws IOException {
        boolean sample = config.isWorkerLoadEnabled();
        if (sample) {
            // A sibling can grow between slot admission and fork. Do not sample under the lock.
            protection.sample(liveLeaves(), WorkerLoadProtection.Trigger.LAUNCH);
        }
        synchronized (this) {
            if (stopped
                    || pending.stopping()
                    || registry.generation(pending.jobId) != pending
                    || registry.hasCleanup()
                    || (sample && !capacity.hasMemoryForLaunch(pending.heapMb))) {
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
    private void observeExit(JobProcessGeneration generation, Boolean clean, Throwable failure) {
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
                registry.retainCleanup(generation, leaf);
            }
            if (child != null && !JobProcessCgroup.isEmpty(leaf)) {
                return;
            }
        }
        if (child != null) {
            exited(child);
        } else {
            synchronized (this) {
                registry.retired(generation);
            }
        }
    }

    /** Joins an in-flight startup for a sibling group of the same job outside the manager lock. */
    private TaskDeployState awaitLaunchAndDeploy(
            JobProcessGeneration pending,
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
        boolean unavailable;
        boolean released;
        synchronized (this) {
            unavailable =
                    !isCurrent(child.generation)
                            || child.generation.stopping()
                            || !child.process.isAlive();
            deployment.dispatched = !unavailable && canExecute(child.jobId, deployment);
            released = !deployment.cancelRequested && !deployment.dispatched;
        }
        if (unavailable || released) {
            String reason = unavailable ? "Job process stopped" : "Slot released";
            TaskDeployState failed =
                    TaskDeployState.failed(
                            new IllegalStateException(reason + " before dispatch for " + location));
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
        CompletableFuture<TaskDeployState> reply =
                child.channel.request("deploy", child.generation.session, local);
        try {
            return finishDispatch(
                    child, location, deployment, reply.get(15, TimeUnit.SECONDS), null);
        } catch (ExecutionException failure) {
            return finishDispatch(child, location, deployment, null, failure.getCause());
        } catch (InterruptedException | TimeoutException uncertain) {
            if (uncertain instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            synchronized (this) {
                deployment.awaitingReply = deployment.terminal == null;
            }
            if (!deployment.awaitingReply) {
                return finishDispatch(child, location, deployment, TaskDeployState.success(), null);
            }
            // A caller timeout is neither rejection nor cancellation. The Master probes this
            // attempt while the channel retains its physical request and drain deadline.
            reply.whenCompleteAsync(
                    (result, error) -> finishDispatch(child, location, deployment, result, error),
                    CompletableFuture.EXECUTOR);
            return TaskDeployState.pending();
        }
    }

    /**
     * A pre-dispatch rejection (including BUSY or an oversized payload) affects this attempt only.
     * Only an actual disconnect requires the OS exit fence. A receipt that won the race survives.
     */
    private TaskDeployState finishDispatch(
            JobProcess child,
            TaskGroupLocation location,
            Deployment deployment,
            TaskDeployState reply,
            Throwable failure) {
        if (failure != null && child.channel.isClosed()) {
            try {
                if (!child.cleanup.toCompletableFuture().get(15, TimeUnit.SECONDS)) {
                    failure.addSuppressed(
                            new IOException("Cannot confirm cleanup for " + location));
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                failure.addSuppressed(interrupted);
            } catch (ExecutionException | TimeoutException cleanupError) {
                failure.addSuppressed(cleanupError);
            }
        }
        TaskDeployState result = failure == null ? reply : TaskDeployState.failed(failure);
        synchronized (this) {
            result = deployment.resolveDeploy(result);
            deployment.awaitingReply = false;
            if (result.isSuccess()
                    && isCurrent(child.generation)
                    && child.groups.get(location) == deployment) {
                child.retained.remove(location);
                if (child.readyAt == 0) {
                    child.readyAt = System.nanoTime();
                }
                if (deployment.terminal == null) {
                    metrics.removePredecessor(location, deployment.executionId, child.liveMetrics);
                }
            }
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

    public Object probeExecution(TaskGroupLocation location, Long expectedId) {
        return snapshot(location, expectedId).probe(expectedId);
    }

    public synchronized ExecutionSnapshot snapshot(TaskGroupLocation location, Long expectedId) {
        JobProcessGeneration generation = registry.generation(location.getJobId());
        Deployment active = generation == null ? null : generation.groups.get(location);
        JobProcess child = generation == null ? null : generation.child;
        Long current = active == null ? null : active.executionId;
        if (child != null && child.draining(location)) {
            current = child.draining.executionId;
        }
        RetainedExecution retained = child == null ? null : child.retained.get(location);
        Deployment pending = reports.pending(location, expectedId);
        return new ExecutionSnapshot(
                current,
                pending == null ? null : pending.executionId,
                retained == null ? null : retained.executionId,
                active != null && !active.result.isDone());
    }

    /** A pending notification is neither an active task nor a retained checkpoint callback. */
    public synchronized Long pendingTerminalExecution(TaskGroupLocation location) {
        Deployment pending = reports.pending(location, null);
        return pending == null ? null : pending.executionId;
    }

    synchronized boolean active(TaskGroupLocation location) {
        JobProcessGeneration generation = registry.generation(location.getJobId());
        return generation != null
                && (generation.groups.containsKey(location)
                        || (generation.child != null && generation.child.draining(location)));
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
        forward(child, operation, operation.getCallerAddress()).join();
    }

    /**
     * Local and remote readers must both pin the enumerator before waiting for its restore. A
     * replacement at the same location cannot receive the original reader's splits.
     */
    CompletableFuture<Object> forward(
            JobProcess child, TracingOperation operation, Address caller) {
        if (!(operation instanceof RestoredSplitOperation)) {
            return child.commands.invoke(operation, caller);
        }
        RestoredSplitOperation splits = (RestoredSplitOperation) operation;
        TaskGroupLocation location = splits.getTaskLocation().getTaskGroupLocation();
        long executionId;
        synchronized (this) {
            Deployment target = child.groups.get(location);
            if (!isCurrent(child.generation)
                    || target == null
                    || !target.dispatched
                    || target.cancelRequested
                    || target.terminal != null) {
                throw new IllegalStateException("No active enumerator for " + location);
            }
            executionId = target.executionId;
        }
        return child.commands.invoke(splits, caller, executionId);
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
            JobProcessGeneration generation = registry.generation(location.getJobId());
            if (generation == null) {
                return;
            }
            child = generation.child;
            deployment = generation.groups.get(location);
            if (deployment == null) {
                if (child != null
                        && child.draining(location)
                        && (expectedId == null || expectedId.equals(child.draining.executionId))
                        && child.finalState == null
                        && child.draining.terminal == null) {
                    // Deployment was rejected, but the master saw an active group during cleanup.
                    child.draining.reporting = true;
                    child.finalState =
                            new TaskExecutionState(
                                    location, ExecutionState.CANCELED, child.draining.executionId);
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
     * Releases only the original execution's metrics and retained callback context. Keep the
     * Hazelcast operation thread free while the last child drains.
     */
    @Override
    public CompletableFuture<Void> cleanAsync(TaskGroupLocation location, long executionId) {
        return CompletableFuture.runAsync(() -> clean(location, executionId), executor);
    }

    public void clean(TaskGroupLocation location, long executionId) {
        JobProcess child;
        synchronized (this) {
            JobProcessGeneration generation = registry.generation(location.getJobId());
            Deployment active = generation == null ? null : generation.groups.get(location);
            if (active != null && active.executionId == executionId) {
                throw new IllegalStateException("Cleanup before execution stopped: " + executionId);
            }
            child = lookup(location);
            if (child == null) {
                metrics.removeExecution(location, executionId, null);
                return;
            }
            if (child.generation.stopping()) {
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
            if (!beginIdleStop(child)) {
                return;
            }
        }
        stop(child);
    }

    @Override
    public void close() {
        List<JobProcess> remaining;
        synchronized (this) {
            stopped = true;
            reports.clear();
            // Keep ownership visible to concurrent probes until each exit is confirmed.
            remaining = liveChildren();
            registry.generations().forEach(JobProcessGeneration::stop);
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
                    registry.retired(child.generation);
                }
            }
        }
    }

    boolean isStopped() {
        return stopped;
    }

    boolean isCurrent(JobProcessGeneration generation) {
        return !stopped && ownsGeneration(generation);
    }

    boolean ownsGeneration(JobProcessGeneration generation) {
        return registry.generation(generation.jobId) == generation;
    }

    void recordSlowLease(long time) {
        capacity.recordSlowLease(time);
    }

    private synchronized JobProcess lookup(TaskGroupLocation location) {
        return liveChild(location.getJobId());
    }

    private JobProcess liveChild(long jobId) {
        JobProcessGeneration generation = registry.generation(jobId);
        return generation == null ? null : generation.child;
    }

    private List<JobProcess> liveChildren() {
        List<JobProcess> result = new ArrayList<>();
        for (JobProcessGeneration generation : registry.generations()) {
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
                    || registry.generation(child.jobId) != child.generation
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
            deployment.reporting = terminal != null;
            boolean retainFinished =
                    terminal != null && terminal.getExecutionState() == ExecutionState.FINISHED;
            if (retainFinished) {
                child.retained.put(group, new RetainedExecution(deployment));
            } else if (beginIdleStop(child)) {
                // A bounded stop may time out or be interrupted. The exit callback owns the
                // reservation and final notification even when stop returns before OS exit.
                child.draining = deployment;
                if (deployment.terminal == null) {
                    child.finalState = terminal;
                }
                stopChild = true;
            } else if (terminal == null) {
                reports.forget(group, deployment);
            }
        }
        if (stopChild) {
            stop(child);
        } else if (!rejected && deployment.terminal != null) {
            deployment.terminal.fenced.complete(null);
        } else if (terminal != null) {
            reports.submitTerminal(terminal);
        }
    }

    /**
     * Runs after OS exit once the managed group is empty, even if its directory is still busy.
     * Removes {@code child} from {@link #registry}, delivers {@link JobProcess#finalState} if
     * present, and asynchronously reports {@code FAILED} (carrying each group's {@code
     * executionId}) only for active deployments that did not already return a synchronous deploy
     * failure. Retained {@code FINISHED} groups are never reported as failed.
     */
    private void exited(JobProcess child) {
        List<Map.Entry<TaskGroupLocation, Deployment>> lost;
        TaskExecutionState finalState;
        boolean requestedStop;
        synchronized (this) {
            requestedStop = child.generation.stopping();
            if (!registry.retired(child.generation) || stopped) {
                return;
            }
            lost = new ArrayList<>(child.groups.entrySet());
            // Between OS exit and a deploy reply, takeover must wait for that same execution.
            child.groups.values().forEach(deployment -> deployment.reporting = true);
            finalState = child.finalState;
            if (child.draining != null && !child.draining.reporting) {
                reports.forget(child.draining.claim.getLocation(), child.draining);
            }
        }
        child.channel.close();
        if (config.isWorkerLoadEnabled() && !lost.isEmpty()) {
            // A retry can arrive before the next heartbeat. Refresh the old JVM's memory
            // footprint off the exit path without advancing the CPU/GC recovery window.
            CompletableFuture.runAsync(
                    () -> protection.sample(liveLeaves(), WorkerLoadProtection.Trigger.EXIT));
        }
        if (child.draining != null && child.draining.terminal != null) {
            child.draining.terminal.fenced.complete(null);
        } else if (finalState != null) {
            reports.submitTerminal(finalState);
        }
        // An early OS exit can win before the deploy continuation removes the group. The
        // receipt already owns the only terminal notification, even if the deploy reply was lost.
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
                    requestedStop && deployment.cancelRequested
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
                            reports.submitTerminal(state);
                        } else if (deployment.cancelRequested) {
                            // The canceling Master may never see the original deploy reply.
                            // Its positive active probe obliges us to report cancellation.
                            reports.submitTerminal(
                                    new TaskExecutionState(
                                            group,
                                            ExecutionState.CANCELED,
                                            deployment.executionId));
                        } else {
                            synchronized (this) {
                                reports.forget(group, deployment);
                            }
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
                        || child.draining(group));
    }

    public void provideMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        Collection<JobProcessMetrics.Group> snapshot;
        synchronized (this) {
            snapshot = metrics.snapshot(liveChildren().stream().map(child -> child.liveMetrics));
        }
        snapshot.forEach(group -> group.provideMetrics(descriptor, context));
    }
}
