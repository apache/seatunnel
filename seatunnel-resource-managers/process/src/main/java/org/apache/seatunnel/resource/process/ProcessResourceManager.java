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

package org.apache.seatunnel.resource.process;

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.resource.process.admission.ProcessAdmission;
import org.apache.seatunnel.resource.process.allocation.JobAllocation;
import org.apache.seatunnel.resource.process.allocation.TaskGroupDeployment;
import org.apache.seatunnel.resource.process.allocation.TaskGroupReports;
import org.apache.seatunnel.resource.process.cgroup.CgroupManager;
import org.apache.seatunnel.resource.process.config.JobHeap;
import org.apache.seatunnel.resource.process.config.ProcessSpecification;
import org.apache.seatunnel.resource.process.lease.WorkerOwnership;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSampler;
import org.apache.seatunnel.resource.process.worker.ipc.TaskIpcAdapter;
import org.apache.seatunnel.resource.process.worker.lifecycle.TaskExecutorProcess;

import com.hazelcast.spi.impl.NodeEngine;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.Serializable;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * One manager per worker. A job's first slot reserves capacity, its first deployment starts the
 * executor, and all subsequent task groups share that launch. No process I/O or cluster RPC runs
 * under the allocation lock. A retiring executor counts until OS exit.
 */
@Slf4j
public final class ProcessResourceManager
        implements ResourceEventHandler<TaskExecutorProcess>, AutoCloseable {
    /**
     * Reservations keyed by job ID. A retiring generation remains charged until its last slot is
     * released and the operating system confirms exit. A stale callback must match the exact
     * allocation before removing an entry.
     */
    private final Map<Long, JobAllocation> jobs = new HashMap<>();

    private final SeaTunnelServer server;
    private final NodeEngine nodeEngine;
    @Getter private final EngineConfig engineConfig;
    private final TaskGroupReports reports;
    private final ResourceManagerDriver<TaskExecutorProcess> driver;
    private final ProcessAdmission admission;
    private final Optional<CgroupManager> groups;
    private final WorkerLoadSampler sampler;
    private boolean sampleFailed;
    private final AtomicBoolean sampling = new AtomicBoolean();
    private final WorkerOwnership ownership;

    /** Serializes watch callbacks independently of process startup and IPC handshakes. */
    private final ScheduledExecutorService mainThreadExecutor;

    /** Runs blocking process creation and handshake work outside the allocation monitor. */
    private final ExecutorService ioExecutor;

    private boolean initialized;
    private boolean closed;

    /**
     * Constructs the local allocator without launching a JVM.
     *
     * @param server parent worker and owner of the connector package client
     * @param driver process driver whose lifecycle belongs to this manager
     * @param groups optional worker subtree shared with the launcher and sampler
     * @param notifyMaster reports terminal states through the parent member
     */
    public ProcessResourceManager(
            SeaTunnelServer server,
            ResourceManagerDriver<TaskExecutorProcess> driver,
            Optional<CgroupManager> groups,
            Consumer<TaskExecutionState> notifyMaster) {
        this.groups = groups;
        this.sampler = new WorkerLoadSampler(groups);
        this.server = server;
        this.nodeEngine = server.getNodeEngine();
        this.engineConfig = server.getSeaTunnelConfig().getEngineConfig();
        this.reports = new TaskGroupReports(notifyMaster);
        this.driver = driver;
        int limit = engineConfig.getJobProcessLimit();
        String memberId = nodeEngine.getLocalMember().getUuid().toString();
        this.admission = new ProcessAdmission(engineConfig, memberId, groups);
        this.ownership = new WorkerOwnership(server, admission::slowRenewal);
        this.mainThreadExecutor =
                Executors.newSingleThreadScheduledExecutor(
                        action -> new Thread(action, "seatunnel-process-events"));
        this.ioExecutor =
                Executors.newFixedThreadPool(
                        Math.max(2, Math.min(8, limit)),
                        action -> new Thread(action, "seatunnel-process-io"));
    }

    /**
     * Starts local process observation before admitting slot reservations.
     *
     * <p>The coordinator owns member synchronization. Initialization failure closes the driver and
     * both executors before propagating the original error.
     */
    public synchronized void init() {
        if (closed || initialized) {
            throw new IllegalStateException(
                    "Process resource manager already initialized or closed");
        }
        try {
            driver.initialize(
                    this,
                    mainThreadExecutor,
                    ioExecutor,
                    () -> nodeEngine.getMasterAddress().toString());
            ownership.start(mainThreadExecutor);
            heartbeat();
            int interval = engineConfig.getWorkerLoadSampleIntervalMs();
            mainThreadExecutor.scheduleWithFixedDelay(
                    this::sampleLoad, interval, interval, TimeUnit.MILLISECONDS);
            initialized = true;
        } catch (Exception failure) {
            try {
                close();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw new IllegalStateException(
                    "Could not initialize process resource manager", failure);
        }
    }

    /**
     * Submits the single launch shared by all task groups of a job. The caller holds the allocation
     * monitor until the request future is visible to concurrent release operations.
     *
     * @param job reservation that received its first deployment
     */
    private void applyWorker(JobAllocation job) {
        CompletableFuture<ProcessSpecification> launch =
                CompletableFuture.supplyAsync(() -> specification(job), ioExecutor);
        CompletableFuture<TaskExecutorProcess> request =
                new CompletableFuture<>(launch.thenCompose(driver::requestWorker));
        job.requestLaunch(request);
        request.whenCompleteAsync((worker, error) -> started(job, worker, error), ioExecutor);
    }

    /** Leave the event thread free to observe exits while the OS sampler is running. */
    private void sampleLoad() {
        if (sampling.compareAndSet(false, true)) {
            CompletableFuture.runAsync(this::heartbeat, ioExecutor)
                    .whenComplete(
                            (unused, failure) -> {
                                sampling.set(false);
                                if (failure != null) {
                                    log.warn("Worker load sample failed", failure);
                                }
                            });
        }
    }

    private void heartbeat() {
        groups.ifPresent(CgroupManager::retryCleanup);
        sample(sampler::sample, admission::update);
    }

    /**
     * Serialize blocking reads and their publication so an older reading cannot win a race with a
     * launch. Slot requests take only the allocation monitor and never wait for OS I/O.
     */
    private <T> void sample(SupplierWithException<T, IOException> read, Consumer<T> publish) {
        synchronized (sampler) {
            T reading;
            try {
                reading = read.get();
            } catch (IOException | RuntimeException failure) {
                synchronized (this) {
                    admission.invalidate();
                }
                if (!sampleFailed) {
                    log.warn("Pausing new worker allocations: cannot sample load", failure);
                }
                sampleFailed = true;
                return;
            }
            synchronized (this) {
                publish.accept(reading);
            }
            sampleFailed = false;
        }
    }

    /** Recheck free memory outside the allocation lock. The grant already owns its channel. */
    private ProcessSpecification specification(JobAllocation job) {
        sample(sampler::sampleMemory, admission::refreshMemory);
        synchronized (this) {
            // Revalidate the exact allocation after sampling outside the manager lock.
            if (jobs.get(job.getId()) != job
                    || !job.isCurrent()
                    || !admission.canLaunch(jobs, job.getHeapMb())) {
                throw new IllegalStateException(
                        "Worker unable to start executor for job " + job.getId());
            }
            job.markLaunchApproved();
        }
        return new ProcessSpecification(
                job.getId(),
                job.getHeapMb(),
                engineConfig.getSlotServiceConfig().getSlotNum(),
                ownership.haltMillis(),
                job.getIpc());
    }

    /**
     * Attaches a watched process to its reservation, then performs the READY handshake outside the
     * manager monitor. Release or shutdown owns any launch that lost its reservation.
     *
     * @param job reservation associated with this launch
     * @param worker process returned by the driver on success
     * @param failure launch failure, or {@code null} on success
     */
    private void started(JobAllocation job, TaskExecutorProcess worker, Throwable failure) {
        if (failure != null) {
            exited(job, failure);
            return;
        }
        synchronized (this) {
            if (jobs.get(job.getId()) != job || !job.isCurrent()) {
                // The releasing thread or driver shutdown owns the in-flight launch.
                job.shutdown();
                return;
            }
            job.attach(worker);
            if (!worker.getProcess().isAlive()) {
                exited(
                        job,
                        new IllegalStateException(
                                "Executor for job " + job.getId() + " exited before IPC startup"));
                return;
            }
        }
        try {
            TaskIpcAdapter adapter = new TaskIpcAdapter(job.getId(), server, worker, job);
            adapter.start();
            if (job.connected(adapter)) {
                log.info(
                        "Job {} started task executor PID {}",
                        job.getId(),
                        worker.getProcess().pid());
            }
        } catch (RuntimeException error) {
            job.exited(error);
            driver.releaseWorker(worker);
        }
    }

    /**
     * Applies an exit only to the matching generation. A replacement with the same job ID may
     * already have been admitted.
     */
    private synchronized void exited(JobAllocation job, Throwable cause) {
        if (jobs.get(job.getId()) == job && job.exited(cause)) {
            jobs.remove(job.getId(), job);
        }
    }

    /** Use the same per-job decision for the coordinator snapshot and the final slot grant. */
    public synchronized void describe(WorkerProfile profile) {
        admission.describe(jobs, profile);
    }

    /**
     * Charges one process reservation for the first slot of a job. Additional slots are subject to
     * the per-job limit and share the same eventual process.
     */
    public boolean reserveSlot(long jobId, String sequence) {
        return reserveSlot(jobId, sequence, 0);
    }

    public synchronized boolean reserveSlot(long jobId, String sequence, int requestedHeapMb) {
        if (!initialized || closed) {
            return false;
        }
        int heapMb = JobHeap.resolve(engineConfig, requestedHeapMb);
        if (!admission.accept(jobs, jobId, heapMb)) {
            return false;
        }
        JobAllocation job = jobs.get(jobId);
        if (job == null) {
            job =
                    new JobAllocation(
                            jobId,
                            getEngineConfig().getJobProcessMaxSlots(),
                            reports,
                            ownership,
                            heapMb,
                            admission.settings(heapMb));
            jobs.put(jobId, job);
        }
        return job.reserveSlot(sequence);
    }

    /**
     * Validate the immutable part of a replay without rechecking transient load or charging twice.
     */
    public synchronized boolean matchesHeap(long jobId, int requestedHeapMb) {
        JobAllocation job = jobs.get(jobId);
        return job != null && job.getHeapMb() == JobHeap.resolve(engineConfig, requestedHeapMb);
    }

    private synchronized JobAllocation lookup(long jobId) {
        return jobs.get(jobId);
    }

    /**
     * Reclaims a reservation only if the matching assignment has been released and no retained task
     * context still needs the process.
     */
    public void releaseSlot(long jobId, String sequence) {
        JobAllocation job = lookup(jobId);
        if (job != null && job.releaseSlot(sequence)) {
            retire(job, "Task executor released after losing its slot");
        }
    }

    /**
     * Waits for an accepted launch and reclaims its OS process without holding the registry lock.
     *
     * <p>A release timeout leaves capacity charged. The process exit callback completes cleanup
     * when termination is confirmed.
     *
     * @param job retiring allocation
     * @param reason diagnostics for attempts interrupted by the release
     */
    private void retire(JobAllocation job, String reason) {
        CompletableFuture<TaskExecutorProcess> request;
        synchronized (this) {
            if (jobs.get(job.getId()) != job) {
                return;
            }
            // A slot may be revoked between claiming the attempt and publishing the launch.
            request = job.getRequest();
        }
        TaskExecutorProcess worker = null;
        if (request != null) {
            worker = request.handle((value, error) -> value).join();
        }
        if (worker != null) {
            try {
                driver.releaseWorker(worker).join();
            } catch (RuntimeException failure) {
                worker.getTerminated()
                        .thenRun(
                                () ->
                                        exited(
                                                job,
                                                new IllegalStateException(
                                                        "Executor exited after cleanup timeout",
                                                        failure)));
                throw failure;
            }
        }
        exited(job, new IllegalStateException(reason));
    }

    /**
     * Claims the execution before resolving connector jars or waiting for shared startup.
     *
     * <p>Concurrent deliveries for the same attempt wait for the first result. Rechecking the
     * assignment immediately before IPC prevents a cancelled deployment from using a recycled slot.
     *
     * @param info immutable deployment from the master
     * @param sequence slot assignment token
     * @return the shared deployment result
     * @throws IllegalStateException if the assignment is stale or another attempt owns the group
     */
    public TaskDeployState deploy(TaskGroupImmutableInformation info, String sequence) {
        JobAllocation job;
        TaskGroupDeployment attempt = new TaskGroupDeployment(info, sequence);
        TaskGroupDeployment claimed;
        synchronized (this) {
            job = jobs.get(info.getJobId());
            if (job == null) {
                throw new IllegalStateException("Expired slot for " + attempt.getGroup());
            }
            claimed = job.claim(attempt);
            if (claimed == attempt && job.getRequest() == null) {
                applyWorker(job);
            }
        }
        if (claimed != attempt) {
            return claimed.awaitResult();
        }
        TaskDeployState result;
        try {
            TaskIpcAdapter adapter = job.awaitReady();
            TaskGroupImmutableInformation resolved = resolveJars(info);
            job.authorize(attempt);
            result = adapter.deploy(resolved);
        } catch (RuntimeException failure) {
            result = TaskDeployState.failed(failure);
        }
        job.complete(attempt, result);
        return result;
    }

    /** Resolve connector jars once on the parent, which owns the cluster package client. */
    private TaskGroupImmutableInformation resolveJars(TaskGroupImmutableInformation info) {
        List<Set<URL>> local = new ArrayList<>(info.getJars());
        for (int i = 0; i < info.getTasksData().size(); i++) {
            Set<ConnectorJarIdentifier> ids = info.getConnectorJarIdentifiers().get(i);
            if (ids != null && !ids.isEmpty()) {
                local.set(
                        i,
                        server.getTaskExecutionService()
                                .getServerConnectorPackageClient()
                                .getConnectorJarFromLocal(ids));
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
                Collections.nCopies(info.getTasksData().size(), Collections.emptySet()));
    }

    /** A matching pending report lets the new master wait for delivery after the JVM exits. */
    public synchronized Serializable probeTaskGroup(TaskGroupLocation group) {
        if (isActive(group)) {
            return Boolean.TRUE;
        }
        TaskGroupDeployment pending = reports.pending(group);
        if (pending != null) {
            return pending.getId();
        }
        return Boolean.FALSE;
    }

    public boolean isActive(TaskGroupLocation group) {
        JobAllocation job = lookup(group.getJobId());
        return job != null && job.isActive(group);
    }

    /** Never fall through to local task execution when a child has lost its assignment. */
    public void forward(TaskLocation target, TracingOperation operation) {
        JobAllocation job = lookup(target.getJobId());
        if (job == null || !job.owns(target.getTaskGroupLocation())) {
            throw new IllegalStateException("No task executor for " + target);
        }
        job.awaitReady().forward(target, operation);
    }

    /**
     * Cancels only the current attempt. An unresponsive executor is retired after the cancellation
     * deadline.
     */
    public void cancel(TaskGroupLocation group, long executionId) {
        JobAllocation job = lookup(group.getJobId());
        if (job != null) {
            job.cancel(
                    group,
                    executionId,
                    () -> retire(job, "Executor did not acknowledge cancellation of " + group));
        }
    }

    /** Drops an acknowledged task context and retires the job if it no longer owns any slots. */
    public CompletableFuture<Void> cleanAsync(TaskGroupLocation group) {
        JobAllocation job = lookup(group.getJobId());
        if (job == null) {
            return CompletableFuture.completedFuture(null);
        }
        return CompletableFuture.runAsync(() -> clean(job, group), ioExecutor);
    }

    public void clean(TaskGroupLocation group) {
        JobAllocation job = lookup(group.getJobId());
        if (job != null) {
            clean(job, group);
        }
    }

    private void clean(JobAllocation job, TaskGroupLocation group) {
        if (job.clean(group)) {
            retire(job, "Task executor released after cleanup");
        }
    }

    /**
     * Handles an unexpected OS exit reported by the watch. Matching the process instance prevents a
     * delayed notification from failing a replacement process.
     *
     * @param worker exact handle observed by the watch
     * @param diagnostics exit code and lease information
     */
    @Override
    public synchronized void onWorkerTerminated(TaskExecutorProcess worker, String diagnostics) {
        for (JobAllocation job : jobs.values()) {
            if (job.getProcess() == worker) {
                exited(
                        job,
                        new IllegalStateException(
                                "Job "
                                        + job.getId()
                                        + " executor "
                                        + worker.getResourceID().getResourceIdString()
                                        + " terminated: "
                                        + diagnostics));
                return;
            }
        }
    }

    /**
     * Stops admitting work when the driver can no longer observe its children. Every unfinished
     * execution receives the driver failure before shutdown.
     */
    @Override
    public synchronized void onError(Throwable error) {
        for (JobAllocation job : new ArrayList<>(jobs.values())) {
            exited(
                    job,
                    new IllegalStateException(
                            "Process driver failed: " + error.getMessage(), error));
        }
        close();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            closeResourceManager();
        } catch (Exception failure) {
            throw new IllegalStateException("Could not close resource manager", failure);
        }
    }

    /**
     * Cancels unpublished launches, releases known processes and drains the driver's remaining
     * launches before stopping the executors.
     *
     * @throws Exception if cleanup fails, with later failures attached as suppressed exceptions
     */
    private void closeResourceManager() throws Exception {
        reports.close();
        Exception failure = null;
        List<CompletableFuture<Void>> releases = new ArrayList<>();
        for (JobAllocation job : jobs.values()) {
            job.shutdown();
            if (job.getRequest() != null && !job.getRequest().isDone()) {
                job.getRequest().cancel(true);
            }
            if (job.getProcess() != null) {
                try {
                    releases.add(driver.releaseWorker(job.getProcess()));
                } catch (RuntimeException error) {
                    failure = ExceptionUtils.collect(failure, error);
                }
            }
        }
        jobs.clear();
        try {
            CompletableFuture.allOf(releases.toArray(new CompletableFuture[0]))
                    .get(20, TimeUnit.SECONDS);
        } catch (Exception error) {
            failure = ExceptionUtils.collect(failure, error);
        }
        try {
            driver.stopWorkers();
        } catch (Exception error) {
            failure = ExceptionUtils.collect(failure, error);
        }
        try {
            driver.close();
        } catch (Exception error) {
            failure = ExceptionUtils.collect(failure, error);
        } finally {
            mainThreadExecutor.shutdownNow();
            ioExecutor.shutdownNow();
        }
        if (failure != null) {
            throw failure;
        }
    }

    public synchronized void collectMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
        jobs.values().forEach(job -> job.collectMetrics(metrics));
    }

    public synchronized void collectMetrics(
            Map<TaskLocation, SeaTunnelMetricsContext> metrics, Map<TaskLocation, String> names) {
        jobs.values().forEach(job -> job.collectMetrics(metrics, names));
    }
}
