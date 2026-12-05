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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.api.event.EventHandler;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.tracing.MDCExecutorService;
import org.apache.seatunnel.api.tracing.MDCTracer;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.common.utils.StringFormatUtils;
import org.apache.seatunnel.engine.cluster.event.EventBuffer;
import org.apache.seatunnel.engine.cluster.event.EventBufferFactory;
import org.apache.seatunnel.engine.cluster.event.InMemoryEventBufferFactory;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ResolvedWorkerPlan;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.config.server.WorkerMode;
import org.apache.seatunnel.engine.common.exception.JobException;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.exception.SavePointFailedException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.cleanup.CleanupStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jobinfo.JobInfoStateStore;
import org.apache.seatunnel.engine.server.common.statestore.jobstate.JobStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.common.statestore.slot.SlotProfileStateStore;
import org.apache.seatunnel.engine.server.common.statestore.timestamp.StateTimestampStateStore;
import org.apache.seatunnel.engine.server.dag.DAGUtils;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.diagnostic.PendingDiagnosticsCollector;
import org.apache.seatunnel.engine.server.diagnostic.PendingJobDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.PendingJobsResponse;
import org.apache.seatunnel.engine.server.diagnostic.PendingQueueSummary;
import org.apache.seatunnel.engine.server.event.JobEventHttpReportHandler;
import org.apache.seatunnel.engine.server.event.JobEventLocalFileHandler;
import org.apache.seatunnel.engine.server.event.JobEventProcessor;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.PendingSourceState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.QuorumResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerResources;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.runtime.CoordinatorRuntime;
import org.apache.seatunnel.engine.server.runtime.HazelcastCoordinatorRuntime;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.JobCounter;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ThreadPoolStatus;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.Getter;
import lombok.NonNull;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.options.EnvCommonOptions.CHECKPOINT_INTERVAL;
import static org.apache.seatunnel.common.constants.JobMode.BATCH;
import static org.apache.seatunnel.engine.server.metrics.JobMetricsUtil.toJobMetricsMap;

/** Coordinates job submission, scheduling, recovery, and event reporting on the master node. */
public class CoordinatorService {
    private static final int PIPELINE_CLEANUP_INTERVAL_SECONDS = 60;
    private final CoordinatorRuntime coordinatorRuntime;
    private final CoordinatorHost seaTunnelServer;
    private final SeaTunnelEngineContext engineContext;
    private final Logger logger;

    private volatile ResourceManager resourceManager;

    /**
     * The current history view, returned by the Lombok getter including after coordinator teardown.
     * Closing the view only deregisters listeners; reads remain valid for requests already in
     * flight. Every activation constructs a fresh instance in {@link #initCoordinatorService()}.
     */
    @Getter private JobHistoryService jobHistoryService;

    /**
     * IMap key is jobId and value is {@link JobInfo}. Tuple2 key is JobMaster init timestamp and
     * value is the jobImmutableInformation which is sent by client when submit job
     *
     * <p>This IMap is used to recovery runningJobInfoStore in JobMaster when a new master node
     * active
     */
    private JobInfoStateStore runningJobInfoStore;

    /**
     * The key is one of jobId {@link
     * org.apache.seatunnel.engine.server.dag.physical.PipelineLocation} and {@link
     * org.apache.seatunnel.engine.server.execution.TaskGroupLocation}.
     *
     * <p>The value is one of {@link JobStatus} {@link PipelineStatus} {@link
     * org.apache.seatunnel.engine.server.execution.ExecutionState}.
     *
     * <p>The store is used to recover running job state in JobMaster when a new master node becomes
     * active.
     */
    private JobStateStore runningJobStateStore;

    /**
     * The key is one of jobId {@link
     * org.apache.seatunnel.engine.server.dag.physical.PipelineLocation} and {@link
     * org.apache.seatunnel.engine.server.execution.TaskGroupLocation}
     *
     * <p>The value is one of {@link org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan}
     * stateTimestamps {@link org.apache.seatunnel.engine.server.dag.physical.SubPlan}
     * stateTimestamps {@link org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex}
     * stateTimestamps
     *
     * <p>This store is used to recover the timestamps in JobMaster when a new master node becomes
     * active
     */
    private StateTimestampStateStore runningJobStateTimestampsIMap;

    /**
     * key: job id; <br>
     * value: job master;
     */
    private final Map<Long, JobMaster> runningJobMasterMap = new ConcurrentHashMap<>();

    private final PeekBlockingQueue<PendingJobInfo> pendingJobQueue =
            new PeekBlockingQueue<>(PendingJobInfo::getJobId);

    // Fair lock that serializes "peek the head job and reserve it for evaluation" across all
    // scheduler generations. Holding this lock around peek+reserve guarantees that at most one
    // thread holds a given job id in schedulingPendingJobIds at any time, so two overlapping
    // scheduler threads (e.g. a stale one still inside preApplyResources and a fresh one started
    // after a master flap) cannot independently reserve the same job.
    private final ReentrantLock pendingJobScheduleLock = new ReentrantLock(true);
    // Monotonically increasing generation counter for scheduler runs. Each scheduler thread
    // snapshots this value at submission time and exits when it is bumped. Bumped inside
    // checkNewActiveMaster and clearCoordinatorService to invalidate any in-flight scheduler.
    private final AtomicLong pendingJobScheduleEpoch = new AtomicLong();
    // JobMasters currently inside jobMaster.preApplyResources(). Interrupted en masse by
    // clearCoordinatorService so they release any pending RPC and stop touching shared state.
    private final Set<JobMaster> schedulingJobMasters = ConcurrentHashMap.newKeySet();
    // Job ids currently reserved by a scheduler thread for evaluation under
    // pendingJobScheduleLock. reservePendingJobInfo adds; releasePendingJobInfo removes. Cleared
    // by clearCoordinatorService so a freshly-restored scheduler can re-reserve jobs after a
    // master flap.
    private final Set<Long> schedulingPendingJobIds = ConcurrentHashMap.newKeySet();

    /**
     * IMap key is {@link PipelineLocation}
     *
     * <p>The value of IMap is map of {@link TaskGroupLocation} and the {@link SlotProfile} it used.
     *
     * <p>This IMap is used to recovery ownedSlotProfilesStore in JobMaster when a new master node
     * active
     */
    private SlotProfileStateStore ownedSlotProfilesStore;

    private CleanupStateStore<PipelineLocation, PipelineCleanupRecord> pendingPipelineCleanupIMap;

    private CleanupStateStore<Long, JobCleanupRecord> pendingJobCleanupIMap;

    /** If this node is a master node */
    private volatile boolean isActive = false;

    private ExecutorService executorService;
    private final ExecutorService metricsFetchExecutor;

    private final ScheduledExecutorService masterActiveListener;

    private final ScheduledExecutorService pipelineCleanupScheduler;

    private final EngineConfig engineConfig;

    private final java.util.function.Supplier<ResourceManager> resourceManagerSupplier;

    private ConnectorPackageService connectorPackageService;

    @Getter private EventProcessor eventProcessor;

    private PassiveCompletableFuture restoreAllJobFromMasterNodeSwitchFuture;

    private final boolean isWaitStrategy;

    private final ScheduleStrategy scheduleStrategy;

    private final AtomicBoolean coordinatorServiceCleared = new AtomicBoolean(false);

    public CoordinatorService(
            @NonNull NodeEngineImpl nodeEngine,
            @NonNull SeaTunnelServer seaTunnelServer,
            @NonNull SeaTunnelEngineContext engineContext,
            EngineConfig engineConfig) {
        this(
                nodeEngine,
                seaTunnelServer,
                engineContext,
                engineConfig,
                new ResourceManagerFactory());
    }

    public CoordinatorService(
            @NonNull NodeEngineImpl nodeEngine,
            @NonNull SeaTunnelServer seaTunnelServer,
            @NonNull SeaTunnelEngineContext engineContext,
            EngineConfig engineConfig,
            ResourceManagerFactory resourceManagerFactory) {
        this(
                new HazelcastCoordinatorRuntime(nodeEngine),
                seaTunnelServer,
                engineContext,
                engineConfig,
                () -> resourceManagerFactory.createResourceManager(nodeEngine, engineConfig));
    }

    /**
     * Creates a coordinator on any control plane.
     *
     * <p>The runtime reaches the workers and allocates ids; the host supplies the services of the
     * process the coordinator runs in; the supplier creates the resource manager on first use, so a
     * coordinator that never schedules a job never touches the worker set.
     *
     * @param coordinatorRuntime control plane the coordinator runs on
     * @param coordinatorHost services of the hosting process
     * @param engineContext shared engine context
     * @param engineConfig engine configuration
     * @param resourceManagerSupplier creates the resource manager on first use
     */
    public CoordinatorService(
            @NonNull CoordinatorRuntime coordinatorRuntime,
            @NonNull CoordinatorHost coordinatorHost,
            @NonNull SeaTunnelEngineContext engineContext,
            EngineConfig engineConfig,
            @NonNull java.util.function.Supplier<ResourceManager> resourceManagerSupplier) {
        this.coordinatorRuntime = coordinatorRuntime;
        this.seaTunnelServer = coordinatorHost;
        this.engineContext = engineContext;
        this.engineConfig = engineConfig;
        this.resourceManagerSupplier = resourceManagerSupplier;
        this.logger = LoggerFactory.getLogger(getClass());
        this.executorService = createCoordinatorExecutor();

        int metricsFetchThreads =
                Math.max(1, Math.min(8, Runtime.getRuntime().availableProcessors()));
        this.metricsFetchExecutor =
                Executors.newFixedThreadPool(
                        metricsFetchThreads,
                        new ThreadFactoryBuilder()
                                .setNameFormat("seatunnel-metrics-fetch-%d")
                                .setDaemon(true)
                                .build());

        masterActiveListener = Executors.newSingleThreadScheduledExecutor();
        masterActiveListener.scheduleAtFixedRate(
                this::checkNewActiveMaster, 0, 100, TimeUnit.MILLISECONDS);
        pipelineCleanupScheduler =
                Executors.newSingleThreadScheduledExecutor(
                        new ThreadFactoryBuilder()
                                .setNameFormat("seatunnel-pipeline-cleanup-%d")
                                .build());
        pipelineCleanupScheduler.scheduleAtFixedRate(
                this::cleanupPendingPipelines,
                PIPELINE_CLEANUP_INTERVAL_SECONDS,
                PIPELINE_CLEANUP_INTERVAL_SECONDS,
                TimeUnit.SECONDS);
        scheduleStrategy = engineConfig.getScheduleStrategy();
        isWaitStrategy = scheduleStrategy.equals(ScheduleStrategy.WAIT);
    }

    private ExecutorService createCoordinatorExecutor() {
        return new ThreadPoolExecutor(
                engineConfig.getCoordinatorServiceConfig().getCoreThreadNum(),
                engineConfig.getCoordinatorServiceConfig().getMaxThreadNum(),
                60L,
                TimeUnit.SECONDS,
                new SynchronousQueue<>(),
                new ThreadFactoryBuilder()
                        .setNameFormat("seatunnel-coordinator-service-%d")
                        .build(),
                new ThreadPoolStatus.RejectionCountingHandler());
    }

    /**
     * Starts the long-lived single-threaded pending job scheduler.
     *
     * <p>The scheduler keeps checking the queue head and only advances a job after resource
     * pre-checks succeed. Unexpected exceptions are logged and retried so one bad scheduling cycle
     * does not terminate future pending-job processing.
     */
    private void startPendingJobScheduleThread() {
        logger.info("Start pending job schedule thread");
        long scheduleEpoch = pendingJobScheduleEpoch.get();
        Runnable pendingJobScheduleTask =
                () -> {
                    Thread.currentThread().setName("pending-job-schedule-runner");
                    while (isPendingJobSchedulerCurrent(scheduleEpoch)) {
                        try {
                            pendingJobSchedule(scheduleEpoch);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        } catch (Throwable e) {
                            if (!isPendingJobSchedulerCurrent(scheduleEpoch)) {
                                return;
                            }
                            logger.error("Error in pending job schedule thread", e);
                            try {
                                Thread.sleep(3000L);
                            } catch (InterruptedException ex) {
                                logger.error("Pending job schedule thread interrupted", ex);
                                Thread.currentThread().interrupt();
                                return;
                            }
                        }
                    }
                };
        executorService.submit(pendingJobScheduleTask);
    }

    /**
     * A scheduler generation is "current" only when this node is still the active master AND no
     * newer generation has been started since this thread was submitted. Every scheduler-loop
     * iteration and every stale-branch decision hinges on this predicate: once it turns false the
     * thread must stop touching shared scheduling state, because a newer generation now owns it.
     */
    private boolean isPendingJobSchedulerCurrent(long scheduleEpoch) {
        return isActive && pendingJobScheduleEpoch.get() == scheduleEpoch;
    }

    /**
     * Reserves the next pending job for evaluation under pendingJobScheduleLock. The returned
     * PendingJobInfo has its job id added to schedulingPendingJobIds, blocking any other scheduler
     * thread from reserving the same job until {@link #releasePendingJobInfo} is called. Returns
     * null only if the queue is empty.
     */
    private PendingJobInfo reservePendingJobInfo() throws InterruptedException {
        pendingJobScheduleLock.lockInterruptibly();
        try {
            PendingJobInfo pendingJobInfo =
                    pendingJobQueue.peekBlocking(
                            jobInfo -> !schedulingPendingJobIds.contains(jobInfo.getJobId()));
            if (Objects.isNull(pendingJobInfo)) {
                return null;
            }
            schedulingPendingJobIds.add(pendingJobInfo.getJobId());
            return pendingJobInfo;
        } finally {
            pendingJobScheduleLock.unlock();
        }
    }

    /**
     * Releases a previously reserved pending job and wakes any other scheduler thread that may be
     * blocked inside reservePendingJobInfo waiting for a non-empty queue. Idempotent: safe to call
     * when the job was never reserved.
     */
    private void releasePendingJobInfo(PendingJobInfo pendingJobInfo) {
        if (Objects.nonNull(pendingJobInfo)
                && schedulingPendingJobIds.remove(pendingJobInfo.getJobId())) {
            pendingJobQueue.release();
        }
    }

    /**
     * Attempts to advance the head job in the pending queue into execution.
     *
     * <p>This method peeks the queue head before removing it so the current job keeps its position
     * while resource pre-allocation is evaluated. If resources are insufficient, the job either
     * stays queued for retry under {@link ScheduleStrategy#WAIT} or is failed before entering
     * {@link JobMaster#run()}. Restored jobs rehydrate pipeline execution state before the new
     * master takes over execution.
     *
     * <p>If {@code scheduleEpoch} no longer matches {@link #pendingJobScheduleEpoch} when this
     * method finishes evaluating resources (because the node stepped down or master ownership
     * transferred), the job's {@link JobMaster} is interrupted, its entry is removed from the
     * pending queue, and the method returns without invoking {@code run()}. A new scheduler thread
     * started for the current epoch will pick up (or rebuild) the job from {@code
     * runningJobInfoStore} instead of re-running the poisoned instance.
     *
     * @throws InterruptedException if queue waiting or retry sleep is interrupted
     * @throws Throwable any unchecked failure from {@code preApplyResources}; the reservation is
     *     released before propagation so a future scheduler iteration can retry.
     */
    private void pendingJobSchedule(long scheduleEpoch) throws Throwable {
        PendingJobInfo pendingJobInfo = reservePendingJobInfo();
        if (Objects.isNull(pendingJobInfo)) {
            // This situation almost never happens because pendingJobSchedule is single-threaded
            logger.warn("The peek job info is null");
            Thread.sleep(3000);
            return;
        }
        Long jobId = pendingJobInfo.getJobId();
        final JobMaster jobMaster = pendingJobInfo.getJobMaster();
        logger.debug(
                String.format(
                        "Start pending job schedule, pendingJob Size : %s",
                        pendingJobQueue.size()));
        logger.debug(
                String.format(
                        "Start calculating whether pending task resources are enough: %s", jobId));

        boolean preApplyResources;
        schedulingJobMasters.add(jobMaster);
        try {
            try {
                prepareDedicatedWorkers(
                        jobMaster,
                        pendingJobInfo.getPendingSourceState() == PendingSourceState.RESTORE);
            } catch (Exception prepareFailure) {
                logger.error(
                        String.format(
                                "Preparing the dedicated workers of job %s failed: %s",
                                jobId, ExceptionUtils.getMessage(prepareFailure)),
                        prepareFailure);
                closeDedicatedWorkers(jobId);
                completeFailJob(jobMaster, prepareFailure);
                pendingJobQueue.remove(pendingJobInfo);
                return;
            }
            preApplyResources = jobMaster.preApplyResources();
        } catch (Throwable e) {
            releasePendingJobInfo(pendingJobInfo);
            throw e;
        } finally {
            schedulingJobMasters.remove(jobMaster);
        }
        try {
            if (!isPendingJobSchedulerCurrent(scheduleEpoch)) {
                jobMaster.interrupt();
                // Drop the poisoned PendingJobInfo from the queue: its JobMaster has been
                // interrupted (which permanently completes jobMasterCompleteFuture exceptionally),
                // so the next-epoch scheduler must not re-dispatch it. Restore on the next
                // activation will rebuild a fresh PendingJobInfo from runningJobInfoStore.
                pendingJobQueue.remove(pendingJobInfo);
                return;
            }
            if (!preApplyResources) {
                try {
                    PendingJobDiagnostic diagnostic =
                            PendingDiagnosticsCollector.collectJobDiagnostic(
                                    pendingJobInfo, Collections.emptyMap(), getResourceManager());
                    pendingJobInfo.recordSnapshot(diagnostic);
                } catch (Exception e) {
                    logger.warn(
                            String.format(
                                    "Collect pending diagnostic for job %s failed: %s",
                                    jobId, ExceptionUtils.getMessage(e)));
                }
                logger.info(
                        String.format(
                                "Current strategy is %s, and resources is not enough, skipping this schedule, JobID: %s",
                                scheduleStrategy, jobId));
                if (isWaitStrategy) {
                    try {
                        Thread.sleep(3000);
                    } catch (InterruptedException e) {
                        logger.error(ExceptionUtils.getMessage(e));
                    }
                    return;
                } else {
                    closeDedicatedWorkers(jobId);
                    completeFailJob(jobMaster);
                    pendingJobQueue.remove(pendingJobInfo);
                    return;
                }
            }
            logger.info(String.format("Resources enough, start running: %s", jobId));
            // When deleting jobmaster from pendingJobQueue, make sure that there is a corresponding
            // jobMaster in the runningJobMasterMap
            runningJobMasterMap.put(jobId, jobMaster);
            pendingJobQueue.remove(pendingJobInfo);
            PendingSourceState pendingSourceState = pendingJobInfo.getPendingSourceState();
            MDCExecutorService mdcExecutorService = MDCTracer.tracing(jobId, executorService);
            mdcExecutorService.submit(
                    () -> {
                        try {
                            String jobFullName = jobMaster.getPhysicalPlan().getJobFullName();
                            JobStatus jobStatus = (JobStatus) runningJobStateStore.get(jobId);
                            if (pendingSourceState == PendingSourceState.RESTORE
                                    && !jobStatus.isEndState()) {
                                jobMaster
                                        .getPhysicalPlan()
                                        .getPipelineList()
                                        .forEach(SubPlan::restorePipelineState);
                            }
                            logger.info(
                                    String.format(
                                            "The %s %s is in %s state, restore pipeline and take over this job running",
                                            pendingSourceState, jobFullName, jobStatus));
                            jobMaster.run();
                        } finally {
                            if (jobMasterCompletedSuccessfully(jobMaster, pendingSourceState)) {
                                runningJobMasterMap.remove(jobId);
                            }
                            // Only a terminal job may reclaim its workers: a coordinator that
                            // merely lost ownership must leave them for its successor to take
                            // over.
                            if (jobMaster.getPhysicalPlan().getJobStatus().isEndState()) {
                                closeDedicatedWorkers(jobId);
                            }
                        }
                    });
        } finally {
            releasePendingJobInfo(pendingJobInfo);
        }
    }

    /**
     * Prepares the dedicated workers of a job before its first slot request.
     *
     * <p>The job enters the pending queue only after its plan is resolved, so preparation reads the
     * plan persisted with the job. A recovered job claims the children the previous coordinator
     * launched instead of launching another set, and the call returns after every expected worker
     * registered, so the following pre-apply sees the full capacity rather than a partial group.
     *
     * @param jobMaster job entering execution
     * @param restore whether this job is being recovered after a coordinator change
     * @throws Exception when no host can place the workers, a worker fails, or registration times
     *     out; the caller fails the job
     */
    private void prepareDedicatedWorkers(JobMaster jobMaster, boolean restore) throws Exception {
        if (engineConfig.getWorkerMode() != WorkerMode.DEDICATED) {
            return;
        }
        ResourceManager resourceManager = getResourceManager();
        if (!(resourceManager instanceof QuorumResourceManager)) {
            throw new IllegalStateException(
                    "worker-mode=dedicated requires the quorum control plane, but the resource "
                            + "manager is "
                            + resourceManager.getClass().getName());
        }
        ResolvedWorkerPlan plan = jobMaster.getResolvedWorkerPlan();
        if (plan == null) {
            throw new IllegalStateException(
                    "Job "
                            + jobMaster.getJobImmutableInformation().getJobId()
                            + " has no resolved dedicated-worker plan");
        }
        QuorumResourceManager manager = (QuorumResourceManager) resourceManager;
        DedicatedWorkerResources<ResourceID> resources =
                manager.prepareDedicatedJob(
                        jobMaster.getJobImmutableInformation().getJobId(), plan, null, restore);
        resources.awaitWorkerRegistration();
    }

    private void closeDedicatedWorkers(long jobId) {
        ResourceManager resourceManager = getResourceManager();
        if (resourceManager instanceof QuorumResourceManager) {
            ((QuorumResourceManager) resourceManager).closeDedicatedJob(jobId);
        }
    }

    /**
     * Completes a pending job as failed before it ever enters the running phase.
     *
     * <p>This path is used when the scheduling strategy does not permit waiting for resources. At
     * this point no task has been deployed to workers, so the coordinator only needs to mark the
     * physical plan failed and complete the job future rather than execute full runtime teardown.
     *
     * @param jobMaster job that could not be scheduled
     */
    private void completeFailJob(JobMaster jobMaster) {
        completeFailJob(jobMaster, new NoEnoughResourceException());
    }

    private void completeFailJob(JobMaster jobMaster, Throwable failure) {
        // If the pending queue is not enabled and resources are insufficient, stop the task from
        // running
        JobResult jobResult = new JobResult(JobStatus.FAILED, ExceptionUtils.getMessage(failure));
        jobMaster.getPhysicalPlan().updateJobState(JobStatus.FAILED);
        jobMaster.getPhysicalPlan().completeJobEndFuture(jobResult);
        // wait job complete
        jobMaster.getJobMasterCompleteFuture().join();
        logger.info(
                String.format(
                        "The job %s is not running: %s",
                        jobMaster.getJobImmutableInformation().getJobId(),
                        ExceptionUtils.getMessage(failure)));
    }

    private boolean jobMasterCompletedSuccessfully(JobMaster jobMaster, PendingSourceState state) {
        return (!jobMaster.getJobMasterCompleteFuture().isCompletedExceptionally()
                        && state == PendingSourceState.RESTORE)
                || (!jobMaster.getJobMasterCompleteFuture().isCancelled()
                        && state == PendingSourceState.SUBMIT);
    }

    /** Creates the event processor that fans out sampled stain trace events to configured sinks. */
    private JobEventProcessor createJobEventProcessor(
            String reportHttpEndpoint,
            Map<String, String> reportHttpHeaders,
            String stainTraceFileBasePath,
            int stainTraceFileMaxEventsPerFile,
            int stainTraceFileMaxSizeMb,
            int stainTraceFileFlushIntervalSeconds,
            EventBufferFactory eventBufferFactory) {
        List<EventHandler> handlers =
                EventProcessor.loadEventHandlers(Thread.currentThread().getContextClassLoader());

        if (reportHttpEndpoint != null) {
            String ringBufferName = "zeta-job-event";
            int maxBufferCapacity = 2000;
            EventBuffer<org.apache.seatunnel.api.event.Event> eventBuffer =
                    eventBufferFactory.create(ringBufferName, maxBufferCapacity);
            JobEventHttpReportHandler httpReportHandler =
                    new JobEventHttpReportHandler(
                            reportHttpEndpoint, reportHttpHeaders, eventBuffer);
            handlers.add(httpReportHandler);
        }

        if (stainTraceFileBasePath != null && !stainTraceFileBasePath.isEmpty()) {
            String ringBufferName = "zeta-stain-trace-file-event";
            int maxBufferCapacity = 2000;
            EventBuffer<org.apache.seatunnel.api.event.Event> eventBuffer =
                    eventBufferFactory.create(ringBufferName, maxBufferCapacity);
            handlers.add(
                    new JobEventLocalFileHandler(
                            stainTraceFileBasePath,
                            java.time.Duration.ofSeconds(stainTraceFileFlushIntervalSeconds),
                            eventBuffer,
                            stainTraceFileMaxEventsPerFile,
                            (long) stainTraceFileMaxSizeMb * 1024 * 1024L));
            logger.info(
                    "StainTrace local file handler enabled, writing to: " + stainTraceFileBasePath);
        }

        logger.info("Loaded event handlers: " + handlers);
        return new JobEventProcessor(handlers);
    }

    public JobMaster getJobMaster(Long jobId) {
        PendingJobInfo pendingJobInfo = pendingJobQueue.getById(jobId);
        if (pendingJobInfo != null) {
            return pendingJobInfo.getJobMaster();
        }
        return runningJobMasterMap.get(jobId);
    }

    private void initCoordinatorService() {
        coordinatorServiceCleared.set(false);
        runningJobInfoStore = engineContext.getStateStores().jobInfoStateStore();
        runningJobStateStore = engineContext.getStateStores().jobStateStore();
        runningJobStateTimestampsIMap = engineContext.getStateStores().stateTimestampStateStore();
        ownedSlotProfilesStore = engineContext.getStateStores().slotProfileStateStore();
        pendingPipelineCleanupIMap = engineContext.getStateStores().pipelineCleanupStateStore();
        pendingJobCleanupIMap = engineContext.getStateStores().jobCleanupStateStore();
        // Never reuse the previous history view: teardown removes its listener registrations,
        // while requests already holding that view may still finish their reads.
        jobHistoryService =
                new JobHistoryService(
                        coordinatorRuntime,
                        runningJobStateStore,
                        logger,
                        pendingJobQueue.getJobIdMap(),
                        runningJobMasterMap,
                        engineContext.getStateStores().finishedJobStateStore(),
                        engineContext.getStateStores().finishedJobMetricsStore(),
                        engineContext.getStateStores().finishedJobDAGInfoStore(),
                        engineConfig.getHistoryJobExpireMinutes());
        // A server that never ran init (local simulation and test doubles) has no buffer factory;
        // job events are diagnostics, so an in-memory buffer is the safe fallback.
        EventBufferFactory eventBufferFactory = seaTunnelServer.getEventBufferFactory();
        if (eventBufferFactory == null) {
            eventBufferFactory = new InMemoryEventBufferFactory();
        }
        eventProcessor =
                createJobEventProcessor(
                        engineConfig.getEventReportHttpApi(),
                        engineConfig.getEventReportHttpHeaders(),
                        engineConfig.getStainTraceFileBasePath(),
                        engineConfig.getStainTraceFileMaxEventsPerFile(),
                        engineConfig.getStainTraceFileMaxSizeMb(),
                        engineConfig.getStainTraceFileFlushIntervalSeconds(),
                        eventBufferFactory);

        // If the user has configured the connector package service, create it on the master node.
        ConnectorJarStorageConfig connectorJarStorageConfig =
                engineConfig.getConnectorJarStorageConfig();
        if (connectorJarStorageConfig.getEnable()) {
            connectorPackageService = new ConnectorPackageService(engineConfig, coordinatorRuntime);
        }

        reschedulePendingJobCleanup();
        restoreAllJobFromMasterNodeSwitchFuture =
                new PassiveCompletableFuture(
                        CompletableFuture.runAsync(
                                this::restoreAllRunningJobFromMasterNodeSwitch, executorService));
    }

    private void reschedulePendingJobCleanup() {
        if (pendingJobCleanupIMap == null || pendingJobCleanupIMap.isEmpty()) {
            return;
        }
        for (Map.Entry<Long, JobCleanupRecord> entry : pendingJobCleanupIMap.entrySet()) {
            schedulePendingJobCleanup(entry.getKey(), entry.getValue());
        }
    }

    private void cleanupPendingPipelines() {
        if (!isActive) {
            return;
        }
        CleanupStateStore<PipelineLocation, PipelineCleanupRecord> pendingCleanupIMap =
                this.pendingPipelineCleanupIMap;
        if (pendingCleanupIMap == null || pendingCleanupIMap.isEmpty()) {
            return;
        }

        try {
            for (Map.Entry<PipelineLocation, PipelineCleanupRecord> entry :
                    pendingCleanupIMap.entrySet()) {
                processPendingPipelineCleanup(entry.getKey(), entry.getValue());
            }
        } catch (HazelcastInstanceNotActiveException e) {
            logger.warn(
                    String.format(
                            "Skip pending pipeline cleanup: hazelcast not active: %s",
                            ExceptionUtils.getMessage(e)));
        } catch (Throwable t) {
            logger.warn(
                    String.format(
                            "Unexpected exception in pending pipeline cleanup: %s",
                            ExceptionUtils.getMessage(t)),
                    t);
        }
    }

    @VisibleForTesting
    void processPendingPipelineCleanup(
            PipelineLocation pipelineLocation, PipelineCleanupRecord record) {
        if (pipelineLocation == null || record == null) {
            return;
        }
        CleanupStateStore<PipelineLocation, PipelineCleanupRecord> pendingCleanupIMap =
                pendingPipelineCleanupIMap;
        if (pendingCleanupIMap == null) {
            return;
        }

        boolean locked = false;
        try {
            pendingCleanupIMap.lock(pipelineLocation);
            locked = true;

            // entrySet() is a snapshot. Revalidate it while holding the same key lock used by
            // restore invalidation so an old execution round cannot clean a newer round.
            PipelineCleanupRecord currentRecord = pendingCleanupIMap.get(pipelineLocation);
            if (!record.equals(currentRecord)) {
                return;
            }
            if (!shouldCleanup(record)) {
                removePendingCleanupRecord(pipelineLocation, record);
                return;
            }

            PipelineStatus currentStatus = getPipelineStatusFromIMap(pipelineLocation);
            if (currentStatus != null && !currentStatus.isEndState()) {
                return;
            }

            long now = System.currentTimeMillis();
            PipelineCleanupRecord updated = copy(record);
            updated.setLastAttemptTimeMillis(now);
            updated.setAttemptCount(record.getAttemptCount() + 1);

            if (!updated.isMetricsImapCleaned() && cleanupPipelineMetrics(pipelineLocation)) {
                updated.setMetricsImapCleaned(true);
            }

            Map<TaskGroupLocation, Address> taskGroups = updated.getTaskGroups();
            if (taskGroups != null && !taskGroups.isEmpty()) {
                for (Map.Entry<TaskGroupLocation, Address> taskGroup : taskGroups.entrySet()) {
                    TaskGroupLocation taskGroupLocation = taskGroup.getKey();
                    if (updated.getCleanedTaskGroups() != null
                            && updated.getCleanedTaskGroups().contains(taskGroupLocation)) {
                        continue;
                    }
                    Address workerAddress = taskGroup.getValue();
                    if (workerAddress == null || !coordinatorRuntime.isMember(workerAddress)) {
                        continue;
                    }
                    try {
                        coordinatorRuntime
                                .callWorker(
                                        workerAddress,
                                        new CleanTaskGroupContextOperation(taskGroupLocation))
                                .get();
                        updated.getCleanedTaskGroups().add(taskGroupLocation);
                    } catch (HazelcastInstanceNotActiveException e) {
                        logger.warn(
                                String.format(
                                        "%s clean TaskGroupContext failed: %s",
                                        taskGroupLocation, ExceptionUtils.getMessage(e)));
                    } catch (Exception e) {
                        logger.warn(
                                String.format(
                                        "%s clean TaskGroupContext failed: %s",
                                        taskGroupLocation, ExceptionUtils.getMessage(e)),
                                e);
                    }
                }
            }

            boolean replaced = pendingCleanupIMap.replace(pipelineLocation, record, updated);
            if (!replaced) {
                return;
            }
            if (updated.isCleaned()) {
                pendingCleanupIMap.remove(pipelineLocation, updated);
            }
        } finally {
            if (locked) {
                pendingCleanupIMap.unlock(pipelineLocation);
            }
        }
    }

    private void removePendingCleanupRecord(
            PipelineLocation pipelineLocation, PipelineCleanupRecord record) {
        try {
            pendingPipelineCleanupIMap.remove(pipelineLocation, record);
        } catch (Exception e) {
            logger.warn(
                    String.format(
                            "Remove pending pipeline cleanup record failed: %s",
                            ExceptionUtils.getMessage(e)),
                    e);
        }
    }

    private boolean shouldCleanup(PipelineCleanupRecord record) {
        if (record == null || record.getFinalStatus() == null) {
            return false;
        }
        if (record.isSavepointEnd()) {
            return false;
        }
        return PipelineStatus.FAILED.equals(record.getFinalStatus())
                || PipelineStatus.CANCELED.equals(record.getFinalStatus())
                || PipelineStatus.FINISHED.equals(record.getFinalStatus());
    }

    private PipelineStatus getPipelineStatusFromIMap(PipelineLocation pipelineLocation) {
        Object state =
                runningJobStateStore != null ? runningJobStateStore.get(pipelineLocation) : null;
        return state instanceof PipelineStatus ? (PipelineStatus) state : null;
    }

    private PipelineCleanupRecord copy(PipelineCleanupRecord record) {
        Map<TaskGroupLocation, Address> taskGroups =
                record.getTaskGroups() == null
                        ? Collections.emptyMap()
                        : new HashMap<>(record.getTaskGroups());
        Set<TaskGroupLocation> cleanedTaskGroups =
                record.getCleanedTaskGroups() == null
                        ? new HashSet<>()
                        : new HashSet<>(record.getCleanedTaskGroups());
        return new PipelineCleanupRecord(
                record.getPipelineLocation(),
                record.getFinalStatus(),
                record.isSavepointEnd(),
                taskGroups,
                cleanedTaskGroups,
                record.isMetricsImapCleaned(),
                record.getCreateTimeMillis(),
                record.getLastAttemptTimeMillis(),
                record.getAttemptCount());
    }

    public void schedulePendingJobCleanup(long jobId, JobCleanupRecord record) {
        if (record == null) {
            return;
        }
        long remainingDelayMillis =
                Math.max(
                        0L,
                        record.getCreateTimeMillis()
                                + engineConfig.getStateCleanupDelayMillis()
                                - System.currentTimeMillis());
        ScheduledExecutorService cleanupScheduler = seaTunnelServer.getMonitorService();
        if (cleanupScheduler == null) {
            cleanupScheduler = masterActiveListener;
        }
        cleanupScheduler.schedule(
                () -> {
                    try {
                        processPendingJobCleanup(jobId, pendingJobCleanupIMap.get(jobId));
                    } catch (Exception e) {
                        logger.warn(
                                String.format(
                                        "Delayed job cleanup failed for job %s: %s",
                                        jobId, ExceptionUtils.getMessage(e)),
                                e);
                    }
                },
                remainingDelayMillis,
                TimeUnit.MILLISECONDS);
    }

    private void processPendingJobCleanup(long jobId, JobCleanupRecord record) {
        if (record == null || pendingJobCleanupIMap == null) {
            return;
        }
        if (!shouldCleanup(record)) {
            removePendingJobCleanupRecord(jobId, record);
            return;
        }
        if (!isCleanupDelayElapsed(record)) {
            // The executor can run slightly before the wall-clock cleanup deadline.
            // Preserve the record by scheduling the remaining delay instead of dropping it.
            schedulePendingJobCleanup(jobId, record);
            return;
        }

        JobInfo currentJobInfo = runningJobInfoStore.get(jobId);
        if (currentJobInfo == null) {
            cleanupPendingJobStateMaps(record);
            removePendingJobCleanupRecord(jobId, record);
            return;
        }
        if (!isCleanupOwnedByCurrentJob(currentJobInfo, jobId, record)) {
            removePendingJobCleanupRecord(jobId, record);
            return;
        }

        if (!runningJobInfoStore.remove(jobId, currentJobInfo)) {
            JobInfo latestJobInfo = runningJobInfoStore.get(jobId);
            if (latestJobInfo == null) {
                cleanupPendingJobStateMaps(record);
                removePendingJobCleanupRecord(jobId, record);
            } else if (!Objects.equals(
                    latestJobInfo.getInitializationTimestamp(),
                    record.getOwnerInitializationTimestamp())) {
                removePendingJobCleanupRecord(jobId, record);
            }
            return;
        }

        cleanupPendingJobStateMaps(record);
        removePendingJobCleanupRecord(jobId, record);
    }

    private void removePendingJobCleanupRecord(long jobId, JobCleanupRecord record) {
        try {
            pendingJobCleanupIMap.remove(jobId, record);
        } catch (Exception e) {
            logger.warn(
                    String.format(
                            "Remove pending job cleanup record failed for job %s: %s",
                            jobId, ExceptionUtils.getMessage(e)),
                    e);
        }
    }

    private boolean shouldCleanup(JobCleanupRecord record) {
        return record.getFinalStatus() != null && record.getFinalStatus().isEndState();
    }

    private boolean isCleanupDelayElapsed(JobCleanupRecord record) {
        long cleanupDueTime =
                record.getCreateTimeMillis() + engineConfig.getStateCleanupDelayMillis();
        return System.currentTimeMillis() >= cleanupDueTime;
    }

    private boolean isCleanupOwnedByCurrentJob(long jobId, JobCleanupRecord record) {
        return isCleanupOwnedByCurrentJob(runningJobInfoStore.get(jobId), jobId, record);
    }

    private boolean isCleanupOwnedByCurrentJob(
            JobInfo currentJobInfo, long jobId, JobCleanupRecord record) {
        if (currentJobInfo == null || record == null) {
            return false;
        }
        if (!Objects.equals(
                currentJobInfo.getInitializationTimestamp(),
                record.getOwnerInitializationTimestamp())) {
            return false;
        }
        Object jobState = runningJobStateStore.get(jobId);
        return jobState instanceof JobStatus && ((JobStatus) jobState).isEndState();
    }

    private void cleanupPendingJobStateMaps(JobCleanupRecord record) {
        removeKeys(runningJobStateStore, record.getStateKeys());
        removeKeys(runningJobStateTimestampsIMap, record.getTimestampKeys());
    }

    private void removeKeys(JobStateStore store, Set<Object> keys) {
        if (store == null || keys == null || keys.isEmpty()) {
            return;
        }
        keys.forEach(store::remove);
    }

    private void removeKeys(StateTimestampStateStore store, Set<Object> keys) {
        if (store == null || keys == null || keys.isEmpty()) {
            return;
        }
        keys.forEach(store::remove);
    }

    private boolean cleanupPipelineMetrics(PipelineLocation pipelineLocation) {
        try {
            seaTunnelServer.removeMetrics(pipelineLocation);
            return true;
        } catch (Exception e) {
            logger.warn(
                    String.format(
                            "Failed to remove metrics context for pipeline %s: %s",
                            pipelineLocation, ExceptionUtils.getMessage(e)),
                    e);
            return false;
        }
    }

    /**
     * Restores all distributed running jobs after this node becomes the active master.
     *
     * <p>The restore process scans shared job metadata, skips jobs that are already owned by the
     * local coordinator, waits for workers to register, and then recreates each missing {@link
     * JobMaster}. Each restored job is re-enqueued as a pending job so it can re-enter the normal
     * scheduling path on the new master.
     */
    private void restoreAllRunningJobFromMasterNodeSwitch() {
        List<Map.Entry<Long, JobInfo>> needRestoreFromMasterNodeSwitchJobs;
        try {
            needRestoreFromMasterNodeSwitchJobs =
                    RetryUtils.retryWithException(
                            () ->
                                    runningJobInfoStore.entrySet().stream()
                                            .filter(
                                                    entry ->
                                                            !runningJobMasterMap.containsKey(
                                                                    entry.getKey()))
                                            .collect(Collectors.toList()),
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    ExceptionUtil::isOperationNeedRetryException,
                                    Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            throw new SeaTunnelEngineException(
                    "Failed to fetch running jobs from IMap during master switch restore", e);
        }
        if (needRestoreFromMasterNodeSwitchJobs.isEmpty()) {
            return;
        }
        // Pre-filter: clean up terminal-state zombie jobs immediately before waiting for workers.
        // Zombies do not need a worker — they only need IMap cleanup. Processing them here avoids
        // blocking zombie cleanup behind the worker-wait loop.
        Iterator<Map.Entry<Long, JobInfo>> zombieIterator =
                needRestoreFromMasterNodeSwitchJobs.iterator();
        while (zombieIterator.hasNext()) {
            Map.Entry<Long, JobInfo> entry = zombieIterator.next();
            Object jobState;
            try {
                jobState =
                        RetryUtils.retryWithException(
                                () -> runningJobStateStore.get(entry.getKey()),
                                new RetryUtils.RetryMaterial(
                                        Constant.OPERATION_RETRY_TIME,
                                        true,
                                        ExceptionUtil::isOperationNeedRetryException,
                                        Constant.OPERATION_RETRY_SLEEP));
            } catch (Exception e) {
                logger.warn(
                        String.format(
                                "Failed to read job state for job %s during zombie pre-filter,"
                                        + " skipping: %s",
                                entry.getKey(), e.getMessage()));
                continue;
            }
            if (jobState instanceof JobStatus && ((JobStatus) jobState).isEndState()) {
                restoreJobFromMasterActiveSwitch(entry.getKey(), entry.getValue());
                zombieIterator.remove();
            }
        }
        if (needRestoreFromMasterNodeSwitchJobs.isEmpty()) {
            return;
        }
        // waiting have worker registered
        while (getResourceManager().workerCount(Collections.emptyMap()) == 0) {
            try {
                logger.info("Waiting for worker registered");
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                logger.error(ExceptionUtils.getMessage(e));
                throw new SeaTunnelEngineException("wait worker register error", e);
            }
        }
        List<CompletableFuture<Void>> collect =
                needRestoreFromMasterNodeSwitchJobs.stream()
                        .map(
                                entry ->
                                        CompletableFuture.runAsync(
                                                () -> {
                                                    logger.info(
                                                            String.format(
                                                                    "begin restore job (%s) from master active switch",
                                                                    entry.getKey()));
                                                    try {
                                                        // skip the job new submit
                                                        if (!runningJobMasterMap.containsKey(
                                                                entry.getKey())) {
                                                            restoreJobFromMasterActiveSwitch(
                                                                    entry.getKey(),
                                                                    entry.getValue());
                                                        }
                                                    } catch (Exception e) {
                                                        logger.error(
                                                                "Failed to restore a job from an active master switch",
                                                                e);
                                                    }
                                                    logger.info(
                                                            String.format(
                                                                    "restore job (%s) from master active switch finished",
                                                                    entry.getKey()));
                                                },
                                                MDCTracer.tracing(entry.getKey(), executorService)))
                        .collect(Collectors.toList());

        try {
            CompletableFuture<Void> voidCompletableFuture =
                    CompletableFuture.allOf(collect.toArray(new CompletableFuture[0]));
            voidCompletableFuture.get();
        } catch (Exception e) {
            logger.error(ExceptionUtils.getMessage(e));
            throw new SeaTunnelEngineException(e);
        }
    }

    /**
     * Recreates a single {@link JobMaster} from distributed metadata after an active-master switch.
     *
     * <p>If the shared runtime state for the job has already disappeared, the stale {@link JobInfo}
     * entry is removed and restore stops. Otherwise a new {@link JobMaster} is initialized in
     * restart mode and re-enqueued as {@link PendingSourceState#RESTORE}, allowing the job to reuse
     * the standard pending-job scheduling flow on the new master.
     *
     * @param jobId restored job identifier
     * @param jobInfo distributed immutable job metadata captured before the master switch
     */
    private void restoreJobFromMasterActiveSwitch(@NonNull Long jobId, @NonNull JobInfo jobInfo) {
        Object jobState;
        try {
            jobState =
                    RetryUtils.retryWithException(
                            () -> runningJobStateStore.get(jobId),
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    ExceptionUtil::isOperationNeedRetryException,
                                    Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            throw new SeaTunnelEngineException(
                    String.format("Job id %s restore failed, can not get job state", jobId), e);
        }
        if (jobState == null) {
            runningJobInfoStore.remove(jobId);
            return;
        }
        if (jobState instanceof JobStatus && ((JobStatus) jobState).isEndState()) {
            JobCleanupRecord cleanupRecord =
                    pendingJobCleanupIMap != null ? pendingJobCleanupIMap.get(jobId) : null;
            if (cleanupRecord != null) {
                schedulePendingJobCleanup(jobId, cleanupRecord);
            } else {
                cleanupTerminalZombieJob(jobId, jobInfo, (JobStatus) jobState);
            }
            return;
        }

        JobMaster jobMaster =
                new JobMaster(
                        jobId,
                        jobInfo.getJobImmutableInformation().toByteArray(),
                        coordinatorRuntime,
                        MDCTracer.tracing(jobId, executorService),
                        getResourceManager(),
                        getJobHistoryService(),
                        runningJobStateStore,
                        runningJobStateTimestampsIMap,
                        ownedSlotProfilesStore,
                        engineConfig,
                        seaTunnelServer);

        try {
            jobMaster.init(jobInfo.getInitializationTimestamp(), true);
        } catch (Exception e) {
            throw new SeaTunnelEngineException(String.format("Job id %s init failed", jobId), e);
        }
        persistResolvedWorkerPlan(jobId, jobInfo, jobMaster);

        PendingJobInfo pendingJobInfo = new PendingJobInfo(PendingSourceState.RESTORE, jobMaster);
        try {
            pendingJobQueue.put(pendingJobInfo);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SeaTunnelEngineException(
                    String.format(
                            "Job id %s restore interrupted while entering pending queue", jobId),
                    e);
        }
        jobMaster.getPhysicalPlan().updateJobState(JobStatus.PENDING);
        logger.info(String.format("The restore job enter pending queue, JobId: %s", jobId));
    }

    private void cleanupTerminalZombieJob(long jobId, JobInfo jobInfo, JobStatus finalStatus) {
        JobImmutableInformation jobImmutableInformation = restoreJobImmutableInformation(jobInfo);
        cleanupTerminalZombieCheckpointIfNecessary(jobId, jobImmutableInformation, finalStatus);
        persistTerminalZombieHistoryIfNecessary(jobId, jobImmutableInformation, finalStatus);
        cleanupPendingJobStateMaps(createTerminalZombieCleanupRecord(jobId, jobInfo, finalStatus));
        runningJobInfoStore.remove(jobId);
    }

    private void cleanupPendingJobStateForRestore(long jobId, JobCleanupRecord record) {
        removeKeys(runningJobStateStore, record.getStateKeys());
        removeKeys(runningJobStateTimestampsIMap, record.getTimestampKeys());
        removePendingJobCleanupRecord(jobId, record);
        runningJobInfoStore.remove(jobId);
    }

    /**
     * Removes pending pipeline cleanup records from an older execution round of the same job.
     *
     * <p>A savepoint-start submission reuses the same job id and pipeline ids, while pipeline
     * cleanup records are keyed only by {@link PipelineLocation}. If a previous FAILED record
     * survives into the restored round, it can delete metrics that the later savepoint-end round
     * must retain.
     *
     * @param jobId job id that is entering a new savepoint-start execution round
     */
    @VisibleForTesting
    void cleanupPendingPipelineCleanupForRestore(long jobId) {
        CleanupStateStore<PipelineLocation, PipelineCleanupRecord> pendingCleanupIMap =
                pendingPipelineCleanupIMap;
        if (pendingCleanupIMap == null || pendingCleanupIMap.isEmpty()) {
            return;
        }
        for (Map.Entry<PipelineLocation, PipelineCleanupRecord> entry :
                pendingCleanupIMap.entrySet()) {
            PipelineLocation pipelineLocation = entry.getKey();
            if (pipelineLocation == null) {
                continue;
            }
            boolean locked = false;
            try {
                pendingCleanupIMap.lock(pipelineLocation);
                locked = true;
                PipelineCleanupRecord currentRecord = pendingCleanupIMap.get(pipelineLocation);
                boolean sameJob =
                        pipelineLocation.getJobId() == jobId
                                || (currentRecord != null
                                        && currentRecord.getPipelineLocation() != null
                                        && currentRecord.getPipelineLocation().getJobId() == jobId);
                if (sameJob) {
                    pendingCleanupIMap.remove(pipelineLocation);
                }
            } finally {
                if (locked) {
                    pendingCleanupIMap.unlock(pipelineLocation);
                }
            }
        }
    }

    /**
     * Polls master ownership and reconciles the local coordinator lifecycle with cluster state.
     *
     * <p>When this node becomes the active master, the coordinator initializes distributed services
     * and triggers job restore. When it loses master ownership, local coordinator state is torn
     * down. Initialization failures are cleaned up locally and retried by later polling cycles.
     *
     * <p>Synchronized on the same monitor as {@link #clearCoordinatorService()} so that the "check
     * ownership then flip {@code isActive}" sequence is atomic. Two threads running this method
     * concurrently could otherwise both observe {@code isActive == false} and both perform the
     * activation block, bumping {@link #pendingJobScheduleEpoch} twice without any step-down in
     * between. The scheduler thread started by the first activation would then see its own epoch as
     * stale once {@code preApplyResources} returns and discard the pending job it had already
     * reserved (interrupt its JobMaster and drop it from {@code pendingJobQueue}) even though this
     * node never actually lost master ownership. Because no {@code clearCoordinatorService()} ran,
     * {@code restoreAllRunningJobFromMasterNodeSwitch} is never triggered to rebuild that entry, so
     * the job would be silently lost. Epoch changes must therefore only ever come from a real
     * activation or a real step-down.
     */
    private synchronized void checkNewActiveMaster() {
        try {
            if (!isActive && this.seaTunnelServer.isMasterNode()) {
                logger.info(
                        "This node become a new active master node, begin init coordinator service");
                if (this.executorService.isShutdown() || this.executorService.isTerminated()) {
                    this.executorService = createCoordinatorExecutor();
                }
                initCoordinatorService();
                pendingJobScheduleEpoch.incrementAndGet();
                isActive = true;
                startPendingJobScheduleThread();
                seaTunnelServer.startRealtimeMetricsService(this);
            } else if (isActive && !this.seaTunnelServer.isMasterNode()) {
                isActive = false;
                logger.info(
                        "This node become leave active master node, begin clear coordinator service");
                seaTunnelServer.stopRealtimeMetricsService();
                clearCoordinatorService();
            }
        } catch (Exception e) {
            isActive = false;
            logger.error("check new active master error, will retry later.", e);
            seaTunnelServer.stopRealtimeMetricsService();
            try {
                clearCoordinatorService();
            } catch (Exception ex) {
                logger.warn("clear coordinator service failed.", ex);
            }
        }
    }

    /**
     * Clears the local coordinator runtime after this node stops serving as the active master.
     *
     * <p>This method interrupts locally owned {@link JobMaster} instances, optionally clears queued
     * pending jobs for wait-based scheduling, and shuts down local services such as the executor,
     * resource manager, and event processor. It does not delete distributed job metadata that a new
     * active master needs for takeover recovery.
     */
    public synchronized void clearCoordinatorService() {
        isActive = false;
        if (!coordinatorServiceCleared.compareAndSet(false, true)) {
            return;
        }
        // Capture the service owned by the coordinator generation being cleared before shutdown
        // waits, so a concurrent re-activation during node shutdown does not make this cleanup
        // close listeners that belong to a later generation.
        JobHistoryService closingJobHistoryService = jobHistoryService;
        pendingJobScheduleEpoch.incrementAndGet();
        schedulingJobMasters.forEach(JobMaster::interrupt);
        schedulingJobMasters.clear();
        schedulingPendingJobIds.clear();
        pendingJobQueue.release();
        // interrupt all JobMaster
        runningJobMasterMap.values().forEach(JobMaster::interrupt);
        // Interrupt and discard every JobMaster currently sitting in pendingJobQueue. This is
        // intentionally unconditional (not gated on isWaitStrategy): every entry in
        // pendingJobQueue corresponds to a JobInfo already persisted in runningJobInfoStore, so
        // clearCoordinatorService can safely drop the local queue copy. Restore on the next
        // activation will rebuild PendingJobInfo entries from runningJobInfoStore via
        // restoreAllRunningJobFromMasterNodeSwitch, producing a single fresh JobMaster per job
        // id. Leaving the stale PendingJobInfo in the queue (the pre-fix behavior for
        // REJECT strategy) caused an interrupted JobMaster's permanently-poisoned
        // jobMasterCompleteFuture to be picked by the next-epoch scheduler and led to duplicate
        // physicalPlan.startJob() invocations for the same job id.
        pendingJobQueue
                .getJobIdMap()
                .values()
                .forEach(
                        pendingJobInfo -> {
                            JobMaster jobMaster = pendingJobInfo.getJobMaster();
                            jobMaster.interrupt();
                        });
        pendingJobQueue.clear();
        executorService.shutdownNow();
        runningJobMasterMap.clear();

        try {
            boolean terminated = executorService.awaitTermination(20, TimeUnit.SECONDS);
            if (!terminated) {
                logger.warn(
                        "Coordinator service executorService did not terminate within 20 seconds.");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.info(
                    "Coordinator service shutdown interrupted while waiting executorService termination, continue cleanup.");
        }

        // The finished-job IMaps are cluster-wide, so the expiration listeners registered by the
        // current JobHistoryService are not released automatically when this node leaves the
        // active master role. Deregister them here, otherwise repeated master role switches
        // accumulate stale listeners that keep old service instances reachable and duplicate
        // finished-job expiration side effects. The instance itself is kept because read paths
        // may still use it until a new active master creates a fresh one.
        if (closingJobHistoryService != null) {
            closingJobHistoryService.close();
        }

        ResourceManager manager = resourceManager;
        resourceManager = null;
        try {
            if (manager != null) {
                manager.close();
            }
        } catch (Exception e) {
            // Continue the shutdown: the event processor and the remaining cleanup must still
            // run even when a resource manager refuses to close.
            logger.warn("close resource manager error: " + e);
        }

        try {
            EventProcessor processor = eventProcessor;
            eventProcessor = null;
            if (processor != null) {
                processor.close();
            }
        } catch (Exception e) {
            throw new SeaTunnelEngineException("close event processor error", e);
        }
    }

    /** Lazy load for resource manager */
    public ResourceManager getResourceManager() {
        if (resourceManager == null) {
            synchronized (this) {
                if (resourceManager == null) {
                    ResourceManager manager = resourceManagerSupplier.get();
                    manager.init();
                    resourceManager = manager;
                }
            }
        }
        return resourceManager;
    }

    /**
     * Returns the resource manager only when it has already been initialized.
     *
     * <p>Unlike {@link #getResourceManager()}, this method never creates or initializes runtime
     * state. Read-only paths such as telemetry collection should use this method to avoid
     * triggering cluster RPCs.
     *
     * @return the initialized resource manager, or {@code null} when it has not been initialized
     */
    public ResourceManager getInitializedResourceManager() {
        return resourceManager;
    }

    /**
     * Submits a job whose description is still an opaque payload of the control plane.
     *
     * <p>The bytes are decoded with the codec of the active control plane, so the same entry point
     * serves a Hazelcast member and a quorum controller.
     *
     * @param jobId job id
     * @param jobImmutableInformation job description bytes
     * @param isStartWithSavePoint whether the job restores from a savepoint
     * @return completion of the submission
     */
    /**
     * Allocates the identity of the next job on this control plane.
     *
     * <p>On the quorum control plane the id comes from a block committed to the metadata log before
     * it is handed out, so a coordinator switch never reissues an id. On the Hazelcast control
     * plane clients allocate their own ids from the shared FlakeId generator and do not call this.
     *
     * @return fresh job id
     */
    public long getNewJobId() {
        return coordinatorRuntime.idGenerator().newId();
    }

    public PassiveCompletableFuture<Void> submitJob(
            long jobId, Data jobImmutableInformation, boolean isStartWithSavePoint) {
        return submitJob(
                jobId,
                jobImmutableInformation == null ? null : jobImmutableInformation.toByteArray(),
                isStartWithSavePoint);
    }

    /**
     * Submits a job described by another control plane's payload bytes.
     *
     * @param jobId job id
     * @param jobImmutableInformation job description bytes
     * @param isStartWithSavePoint whether the job restores from a savepoint
     * @return completion of the submission
     */
    public PassiveCompletableFuture<Void> submitJob(
            long jobId, byte[] jobImmutableInformation, boolean isStartWithSavePoint) {
        CompletableFuture<Void> jobSubmitFuture = new CompletableFuture<>();

        // Check if the current jobID is already running. If so, complete the submission
        // successfully.
        // This avoids potential issues like redundant job restores or other anomalies.
        if (getJobMaster(jobId) != null) {
            logger.warn(
                    String.format(
                            "The job %s is currently running; no need to submit again.", jobId));
            jobSubmitFuture.complete(null);
            return new PassiveCompletableFuture<>(jobSubmitFuture);
        }

        MDCExecutorService mdcExecutorService = MDCTracer.tracing(jobId, executorService);
        mdcExecutorService.submit(
                () -> {
                    JobMaster jobMaster = null;
                    JobInfo submittedJobInfo = null;
                    try {
                        JobImmutableInformation submittedJobImmutableInformation =
                                deserializeJobImmutableInformation(jobImmutableInformation);
                        validateCheckpointRestoreSourceJobIsTerminal(
                                submittedJobImmutableInformation, jobId);
                        if (isStartWithSavePoint) {
                            cleanupPendingPipelineCleanupForRestore(jobId);
                        }
                        JobCleanupRecord pendingCleanupRecord =
                                pendingJobCleanupIMap != null
                                        ? pendingJobCleanupIMap.get(jobId)
                                        : null;
                        if (pendingCleanupRecord != null
                                && isCleanupOwnedByCurrentJob(jobId, pendingCleanupRecord)) {
                            if (isStartWithSavePoint) {
                                cleanupPendingJobStateForRestore(jobId, pendingCleanupRecord);
                            } else {
                                throw new JobException(
                                        String.format(
                                                "The job id %s is waiting for terminal state cleanup, please retry later.",
                                                jobId));
                            }
                        }

                        jobMaster =
                                new JobMaster(
                                        jobId,
                                        jobImmutableInformation,
                                        coordinatorRuntime,
                                        mdcExecutorService,
                                        getResourceManager(),
                                        getJobHistoryService(),
                                        runningJobStateStore,
                                        runningJobStateTimestampsIMap,
                                        ownedSlotProfilesStore,
                                        engineConfig,
                                        seaTunnelServer);
                        if (!isStartWithSavePoint
                                && getJobHistoryService().getJobMetrics(jobId)
                                        != JobMetrics.empty()) {
                            throw new JobException(
                                    String.format(
                                            "The job id %s has already been submitted and is not starting with a savepoint.",
                                            jobId));
                        }
                        long initializationTimestamp = System.currentTimeMillis();
                        submittedJobInfo =
                                new JobInfo(
                                        initializationTimestamp,
                                        new HeapData(jobImmutableInformation));
                        runningJobInfoStore.put(jobId, submittedJobInfo);
                        jobMaster.init(initializationTimestamp, false);
                        submittedJobInfo =
                                persistResolvedWorkerPlan(jobId, submittedJobInfo, jobMaster);
                        // Initialize the JobMaster and add it to the pendingJobQueue, ensuring that
                        // calling the getJobMaster method does not return NULL when the
                        // jobSubmitFuture is still running.
                        PendingJobInfo pendingJobInfo =
                                new PendingJobInfo(PendingSourceState.SUBMIT, jobMaster);
                        pendingJobQueue.put(pendingJobInfo);
                        // We specify that when init is complete, the submitJob is complete.
                        jobSubmitFuture.complete(null);
                    } catch (Throwable e) {
                        String errorMsg = ExceptionUtils.getMessage(e);
                        logger.error(String.format("submit job %s error %s ", jobId, errorMsg));
                        jobSubmitFuture.completeExceptionally(new JobException(errorMsg));
                    }
                    if (!jobSubmitFuture.isCompletedExceptionally()) {
                        jobMaster.getPhysicalPlan().updateJobState(JobStatus.PENDING);
                        logger.info(
                                String.format(
                                        "The submit job enter the pending queue , jobId: %s , jobName: %s",
                                        jobId,
                                        jobMaster.getJobImmutableInformation().getJobName()));
                    } else {
                        if (submittedJobInfo != null) {
                            runningJobInfoStore.remove(jobId, submittedJobInfo);
                        }
                        runningJobMasterMap.remove(jobId);
                        pendingJobQueue.removeById(jobId);
                    }
                });
        return new PassiveCompletableFuture<>(jobSubmitFuture);
    }

    private void validateCheckpointRestoreSourceJobIsTerminal(
            JobImmutableInformation jobImmutableInformation, long destinationJobId) {
        CheckpointRestoreValidator.validate(
                jobImmutableInformation, destinationJobId, this::resolveSourceJobStatusForRestore);
    }

    /**
     * Writes the resolved dedicated-worker plan back into the job record.
     *
     * <p>The plan is resolved from the scheduling coordinator's configuration, so it must be stored
     * before the job runs; a later coordinator then reads it instead of resolving a different
     * specification from its own defaults. Shared-mode jobs keep their record untouched.
     *
     * @param jobId job being persisted
     * @param jobInfo current record
     * @param jobMaster initialized job master
     * @return the record now stored, or the passed record when no plan was resolved
     */
    private JobInfo persistResolvedWorkerPlan(long jobId, JobInfo jobInfo, JobMaster jobMaster) {
        if (jobMaster.getResolvedWorkerPlan() == null) {
            return jobInfo;
        }
        byte[] payload =
                coordinatorRuntime
                        .taskPayloadSerializer()
                        .serialize(jobMaster.getJobImmutableInformation());
        JobInfo updated = new JobInfo(jobInfo.getInitializationTimestamp(), new HeapData(payload));
        runningJobInfoStore.put(jobId, updated);
        return updated;
    }

    private JobImmutableInformation deserializeJobImmutableInformation(
            byte[] jobImmutableInformation) {
        if (jobImmutableInformation == null) {
            return null;
        }
        return (JobImmutableInformation)
                coordinatorRuntime.taskPayloadSerializer().deserialize(jobImmutableInformation);
    }

    private JobStatus resolveSourceJobStatusForRestore(long sourceJobId) {
        if (pendingJobQueue.contains(sourceJobId)) {
            return JobStatus.PENDING;
        }
        JobMaster runningSourceJobMaster = runningJobMasterMap.get(sourceJobId);
        if (runningSourceJobMaster != null) {
            JobStatus runningStatus = runningSourceJobMaster.getJobStatus();
            return runningStatus == null ? JobStatus.RUNNING : runningStatus;
        }
        Object state = runningJobStateStore.get(sourceJobId);
        return state instanceof JobStatus ? (JobStatus) state : null;
    }

    public PassiveCompletableFuture<Void> savePoint(long jobId) {
        CompletableFuture<Void> voidCompletableFuture = new CompletableFuture<>();
        if (!runningJobMasterMap.containsKey(jobId)) {
            SavePointFailedException exception =
                    new SavePointFailedException(
                            "The job with id '" + jobId + "' not running, save point failed");
            logger.warn(exception.getMessage(), exception);
            voidCompletableFuture.completeExceptionally(exception);
        } else {
            voidCompletableFuture =
                    new PassiveCompletableFuture<>(
                            CompletableFuture.supplyAsync(
                                    () -> {
                                        JobMaster runningJobMaster = runningJobMasterMap.get(jobId);
                                        if (!runningJobMaster.savePoint().join()) {
                                            throw new SavePointFailedException(
                                                    "The job with id '"
                                                            + jobId
                                                            + "' save point failed");
                                        }
                                        try {
                                            waitForJobComplete(jobId).get();
                                        } catch (Throwable e) {
                                            logger.warn(
                                                    String.format(
                                                            "The job with id '%s' waiting state complete failed",
                                                            jobId));
                                        }
                                        return null;
                                    },
                                    executorService));
        }
        return new PassiveCompletableFuture<>(voidCompletableFuture);
    }

    public PassiveCompletableFuture<JobResult> waitForJobComplete(long jobId) {
        // must wait for all job restore complete
        restoreAllJobFromMasterNodeSwitchFuture.join();
        JobMaster runningJobMaster = getJobMaster(jobId);
        if (runningJobMaster == null) {
            // Because operations on Imap cannot be performed within Operation.
            CompletableFuture<JobHistoryService.JobState> jobStateFuture =
                    CompletableFuture.supplyAsync(
                            () -> jobHistoryService.getJobDetailState(jobId), executorService);
            JobHistoryService.JobState jobState = null;
            try {
                jobState = jobStateFuture.get();
            } catch (Exception e) {
                throw new SeaTunnelEngineException("get job state error", e);
            }

            CompletableFuture<JobResult> future = new CompletableFuture<>();
            if (jobState == null) {
                future.complete(new JobResult(JobStatus.UNKNOWABLE, null));
            } else {
                future.complete(new JobResult(jobState.getJobStatus(), jobState.getErrorMessage()));
            }
            return new PassiveCompletableFuture<>(future);
        } else {
            return new PassiveCompletableFuture<>(runningJobMaster.getJobMasterCompleteFuture());
        }
    }

    public PassiveCompletableFuture<Void> cancelJob(long jobId) {
        JobMaster runningJobMaster = getJobMaster(jobId);
        if (runningJobMaster == null) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            future.complete(null);
            return new PassiveCompletableFuture<>(future);
        } else {
            boolean isPendingJob = pendingJobQueue.contains(jobId);
            // Cancel pending tasks
            if (isPendingJob) {
                pendingJobQueue.removeById(jobId);
                logger.debug(String.format("Cancel pending tasks : %s", jobId));
            }
            return new PassiveCompletableFuture<>(
                    CompletableFuture.supplyAsync(
                            () -> {
                                runningJobMaster.cancelJob();
                                return null;
                            },
                            executorService));
        }
    }

    public PassiveCompletableFuture<Void> stopJob(long jobId) {
        JobMaster runningJobMaster = getJobMaster(jobId);
        if (runningJobMaster == null) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            future.complete(null);
            return new PassiveCompletableFuture<>(future);
        } else {
            boolean isPendingJob = pendingJobQueue.contains(jobId);
            if (isPendingJob) {
                pendingJobQueue.removeById(jobId);
                logger.debug(String.format("Stop pending tasks : %s", jobId));
            }
            return new PassiveCompletableFuture<>(
                    CompletableFuture.supplyAsync(
                            () -> {
                                runningJobMaster.stopJob();
                                return null;
                            },
                            executorService));
        }
    }

    public JobStatus getJobStatus(long jobId) {
        if (pendingJobQueue.contains(jobId)) {
            return JobStatus.PENDING;
        }
        JobMaster runningJobMaster = runningJobMasterMap.get(jobId);
        if (runningJobMaster == null) {
            return resolveHistoryStatus(jobHistoryService.getJobDetailState(jobId));
        }
        JobStatus jobStatus = runningJobMaster.getJobStatus();
        if (jobStatus == null) {
            return resolveHistoryStatus(jobHistoryService.getFinishedJobStateStore().get(jobId));
        }
        return jobStatus;
    }

    static JobStatus resolveHistoryStatus(JobHistoryService.JobState jobState) {
        return jobState == null || jobState.getJobStatus() == null
                ? JobStatus.UNKNOWABLE
                : jobState.getJobStatus();
    }

    public boolean shouldShowAsRunningJob(long jobId) {
        JobStatus status = getJobStatus(jobId);
        return status != null && !status.isEndState();
    }

    public JobMetrics getJobMetrics(long jobId) {
        if (pendingJobQueue.contains(jobId)) {
            // Tasks in pending, metric data is empty
            return JobMetrics.empty();
        }
        JobMaster runningJobMaster = runningJobMasterMap.get(jobId);
        if (runningJobMaster == null) {
            return jobHistoryService.getJobMetrics(jobId);
        }
        JobMetrics jobMetrics = JobMetricsUtil.toJobMetrics(runningJobMaster.getCurrJobMetrics());
        JobMetrics jobMetricsImap = jobHistoryService.getJobMetrics(jobId);
        return jobMetricsImap != JobMetrics.empty() ? jobMetricsImap.merge(jobMetrics) : jobMetrics;
    }

    public Map<Long, JobMetrics> getRunningJobMetrics() {
        final Set<Long> runningJobIds = runningJobMasterMap.keySet();
        Set<Address> addresses =
                collectRunningWorkerAddresses(ownedSlotProfilesStore, runningJobIds);

        List<RawJobMetrics> metrics = new ArrayList<>();

        addresses.forEach(
                address -> {
                    try {
                        if (coordinatorRuntime.isMember(address)) {
                            RawJobMetrics rawJobMetrics =
                                    (RawJobMetrics)
                                            coordinatorRuntime
                                                    .callWorker(
                                                            address,
                                                            new GetMetricsOperation(runningJobIds))
                                                    .get();
                            metrics.add(rawJobMetrics);
                        }
                    }
                    // HazelcastInstanceNotActiveException. It means that the node is
                    // offline, so waiting for the taskGroup to restore can be successful
                    catch (HazelcastInstanceNotActiveException e) {
                        logger.warn(
                                String.format(
                                        "get metrics with exception: %s.",
                                        ExceptionUtils.getMessage(e)));
                    } catch (Exception e) {
                        throw new SeaTunnelException(e.getMessage());
                    }
                });

        Map<Long, JobMetrics> longJobMetricsMap = toJobMetricsMap(metrics);

        longJobMetricsMap.forEach(
                (jobId, jobMetrics) -> {
                    JobMetrics jobMetricsImap = jobHistoryService.getJobMetrics(jobId);
                    if (jobMetricsImap != JobMetrics.empty()) {
                        longJobMetricsMap.put(jobId, jobMetricsImap.merge(jobMetrics));
                    }
                });

        return longJobMetricsMap;
    }

    /**
     * Get metrics for the specified running jobs.
     *
     * <p>This method is best-effort: if a worker node is unreachable or times out, its metrics will
     * be skipped.
     */
    public Map<Long, JobMetrics> getRunningJobMetrics(Set<Long> runningJobIds, long timeoutMs) {
        return getRunningJobMetrics(runningJobIds, timeoutMs, null);
    }

    /**
     * Get metrics for the specified running jobs with optional metric-name prefix filtering.
     *
     * <p>This method is best-effort: if a worker node is unreachable or times out, its metrics will
     * be skipped.
     */
    public Map<Long, JobMetrics> getRunningJobMetrics(
            Set<Long> runningJobIds, long timeoutMs, String[] metricNamePrefixes) {
        if (runningJobIds == null || runningJobIds.isEmpty()) {
            return Collections.emptyMap();
        }

        Set<Address> addresses =
                collectRunningWorkerAddresses(ownedSlotProfilesStore, runningJobIds);

        List<RawJobMetrics> metrics = new ArrayList<>();
        for (Address address : addresses) {
            try {
                if (coordinatorRuntime.isMember(address)) {
                    RawJobMetrics rawJobMetrics =
                            (RawJobMetrics)
                                    coordinatorRuntime
                                            .callWorker(
                                                    address,
                                                    new GetMetricsOperation(
                                                            runningJobIds, metricNamePrefixes))
                                            .get(timeoutMs, TimeUnit.MILLISECONDS);
                    metrics.add(rawJobMetrics);
                }
            } catch (TimeoutException e) {
                logger.warn(String.format("get metrics timeout from worker %s", address));
            } catch (HazelcastInstanceNotActiveException e) {
                logger.warn(
                        String.format(
                                "get metrics with exception: %s.", ExceptionUtils.getMessage(e)));
            } catch (Exception e) {
                logger.warn(
                        String.format(
                                "get metrics from worker %s failed: %s",
                                address, ExceptionUtils.getMessage(e)));
            }
        }

        Map<Long, JobMetrics> longJobMetricsMap = toJobMetricsMap(metrics);

        longJobMetricsMap.forEach(
                (jobId, jobMetrics) -> {
                    JobMetrics jobMetricsImap = jobHistoryService.getJobMetrics(jobId);
                    if (jobMetricsImap != JobMetrics.empty()) {
                        longJobMetricsMap.put(jobId, jobMetricsImap.merge(jobMetrics));
                    }
                });

        return longJobMetricsMap;
    }

    /**
     * Get raw metrics blobs for the specified running jobs.
     *
     * <p>This is used by lightweight services (e.g. realtime observability) to parse only required
     * metrics without materializing {@link JobMetrics} (which may cause heavy allocations).
     *
     * <p>Note: {@code timeoutMs} is treated as an overall time budget for the whole fetch (not per
     * worker). This avoids the master-side collector thread being blocked for {@code N * timeoutMs}
     * in large clusters when many workers are slow or unreachable.
     */
    public List<RawJobMetrics> getRunningJobRawMetrics(
            Set<Long> runningJobIds, long timeoutMs, String[] metricNamePrefixes) {
        if (runningJobIds == null || runningJobIds.isEmpty()) {
            return Collections.emptyList();
        }

        Set<Address> addresses =
                collectRunningWorkerAddresses(ownedSlotProfilesStore, runningJobIds);
        if (addresses.isEmpty()) {
            return Collections.emptyList();
        }
        long budgetMs = Math.max(0L, timeoutMs);
        if (budgetMs == 0L) {
            return Collections.emptyList();
        }

        List<java.util.concurrent.Callable<RawJobMetrics>> tasks =
                new ArrayList<>(addresses.size());
        for (Address address : addresses) {
            tasks.add(
                    () ->
                            fetchRawMetricsFromWorker(
                                    address, runningJobIds, metricNamePrefixes, budgetMs));
        }

        List<RawJobMetrics> metrics = new ArrayList<>();
        List<Future<RawJobMetrics>> futures;
        try {
            futures = metricsFetchExecutor.invokeAll(tasks, budgetMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Collections.emptyList();
        }

        for (Future<RawJobMetrics> f : futures) {
            try {
                if (f.isCancelled()) {
                    continue;
                }
                RawJobMetrics m = f.get();
                if (m != null) {
                    metrics.add(m);
                }
            } catch (Exception ignored) {
                // ignored: detailed warnings are logged in fetchRawMetricsFromWorker
            }
        }
        return metrics;
    }

    @VisibleForTesting
    static Set<Address> collectRunningWorkerAddresses(
            Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfiles,
            Set<Long> runningJobIds) {
        if (ownedSlotProfiles == null) {
            return Collections.emptySet();
        }
        return collectRunningWorkerAddresses(ownedSlotProfiles.entrySet(), runningJobIds);
    }

    static Set<Address> collectRunningWorkerAddresses(
            SlotProfileStateStore ownedSlotProfiles, Set<Long> runningJobIds) {
        if (ownedSlotProfiles == null) {
            return Collections.emptySet();
        }
        return collectRunningWorkerAddresses(ownedSlotProfiles.entrySet(), runningJobIds);
    }

    private static Set<Address> collectRunningWorkerAddresses(
            Iterable<? extends Map.Entry<PipelineLocation, Map<TaskGroupLocation, SlotProfile>>>
                    ownedSlotProfiles,
            Set<Long> runningJobIds) {
        if (runningJobIds == null || runningJobIds.isEmpty()) {
            return Collections.emptySet();
        }

        Set<Address> addresses = new HashSet<>();
        // Realtime metrics polling can start before coordinator state is fully initialized.
        for (Map.Entry<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> entry :
                ownedSlotProfiles) {
            PipelineLocation pipelineLocation = entry.getKey();
            Map<TaskGroupLocation, SlotProfile> pipelineOwnedSlotProfiles = entry.getValue();
            if (pipelineLocation == null
                    || pipelineOwnedSlotProfiles == null
                    || !runningJobIds.contains(pipelineLocation.getJobId())) {
                continue;
            }
            pipelineOwnedSlotProfiles
                    .values()
                    .forEach(
                            ownedSlotProfile -> {
                                if (ownedSlotProfile != null
                                        && ownedSlotProfile.getWorker() != null) {
                                    addresses.add(ownedSlotProfile.getWorker());
                                }
                            });
        }
        return addresses;
    }

    private RawJobMetrics fetchRawMetricsFromWorker(
            Address address, Set<Long> runningJobIds, String[] metricNamePrefixes, long timeoutMs) {
        try {
            if (address == null) {
                return null;
            }
            if (!coordinatorRuntime.isMember(address)) {
                return null;
            }
            return (RawJobMetrics)
                    coordinatorRuntime
                            .callWorker(
                                    address,
                                    new GetMetricsOperation(runningJobIds, metricNamePrefixes))
                            .get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            logger.warn(String.format("get metrics timeout from worker %s", address));
            return null;
        } catch (HazelcastInstanceNotActiveException e) {
            logger.warn(
                    String.format("get metrics with exception: %s.", ExceptionUtils.getMessage(e)));
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (Exception e) {
            logger.warn(
                    String.format(
                            "get metrics from worker %s failed: %s",
                            address, ExceptionUtils.getMessage(e)));
            return null;
        }
    }

    public JobDAGInfo getJobInfo(long jobId) {
        JobDAGInfo jobInfo = jobHistoryService.getJobDAGInfo(jobId);
        if (jobInfo != null) {
            return jobInfo;
        }

        JobMaster runningJobMaster = runningJobMasterMap.get(jobId);
        if (runningJobMaster != null) {
            return runningJobMaster.getJobDAGInfo();
        }

        PendingJobInfo pendingJobInfo = pendingJobQueue.getById(jobId);
        if (pendingJobInfo != null) {
            return pendingJobInfo.getJobMaster().getJobDAGInfo();
        }

        JobInfo runningJobInfo = runningJobInfoStore.get(jobId);
        if (runningJobInfo != null) {
            return restoreJobDAGInfo(runningJobInfo);
        }

        throw new JobNotFoundException(String.format("Job %s not found", jobId));
    }

    private JobDAGInfo restoreJobDAGInfo(JobInfo jobInfo) {
        JobImmutableInformation jobImmutableInformation = restoreJobImmutableInformation(jobInfo);
        return restoreJobDAGInfo(jobImmutableInformation);
    }

    private JobDAGInfo restoreJobDAGInfo(JobImmutableInformation jobImmutableInformation) {
        ClassLoaderService classLoaderService = seaTunnelServer.getClassLoaderService();
        LogicalDag logicalDag =
                DAGUtils.restoreLogicalDag(
                        jobImmutableInformation,
                        coordinatorRuntime.taskPayloadSerializer(),
                        classLoaderService);
        return DAGUtils.getJobDAGInfo(
                logicalDag,
                jobImmutableInformation,
                engineConfig,
                true,
                new ExecutionAddress(
                        coordinatorRuntime.localAddress().getHost(),
                        coordinatorRuntime.localAddress().getPort()),
                new HashSet<>());
    }

    private JobImmutableInformation restoreJobImmutableInformation(JobInfo jobInfo) {
        return (JobImmutableInformation)
                coordinatorRuntime
                        .taskPayloadSerializer()
                        .deserialize(jobInfo.getJobImmutableInformation().toByteArray());
    }

    private void cleanupTerminalZombieCheckpointIfNecessary(
            long jobId, JobImmutableInformation jobImmutableInformation, JobStatus finalStatus) {
        if (finalStatus != JobStatus.FINISHED && finalStatus != JobStatus.CANCELED) {
            return;
        }
        if (isCheckpointEnabled(jobImmutableInformation.getJobConfig())
                && seaTunnelServer.getCheckpointService() != null) {
            if (finalStatus == JobStatus.CANCELED
                    && shouldRetainCheckpointAfterJobCancelled(jobImmutableInformation)) {
                logger.info(
                        String.format(
                                "Job %d has retain-after-job-cancelled enabled, retaining checkpoint data",
                                jobId));
            } else {
                seaTunnelServer
                        .getCheckpointService()
                        .getCheckpointStorage()
                        .deleteCheckpoint(jobId + "");
            }
        }
        if (seaTunnelServer.getCheckpointMonitorService() != null) {
            seaTunnelServer.getCheckpointMonitorService().cleanupJob(jobId);
        }
    }

    private boolean shouldRetainCheckpointAfterJobCancelled(
            JobImmutableInformation jobImmutableInformation) {
        if (jobImmutableInformation == null || jobImmutableInformation.getJobConfig() == null) {
            return engineConfig.getCheckpointConfig().isRetainAfterJobCancelled();
        }
        Map<String, Object> jobEnv = jobImmutableInformation.getJobConfig().getEnvOptions();
        if (jobEnv != null
                && jobEnv.containsKey(
                        EnvCommonOptions.CHECKPOINT_RETAIN_AFTER_JOB_CANCELLED.key())) {
            return Boolean.parseBoolean(
                    jobEnv.get(EnvCommonOptions.CHECKPOINT_RETAIN_AFTER_JOB_CANCELLED.key())
                            .toString());
        }
        return engineConfig.getCheckpointConfig().isRetainAfterJobCancelled();
    }

    private boolean isCheckpointEnabled(JobConfig jobConfig) {
        if (jobConfig == null) {
            return true;
        }
        return jobConfig.getJobContext().getJobMode() != BATCH
                || jobConfig.getEnvOptions().containsKey(CHECKPOINT_INTERVAL.key());
    }

    private void persistTerminalZombieHistoryIfNecessary(
            long jobId, JobImmutableInformation jobImmutableInformation, JobStatus finalStatus) {
        JobHistoryService historyService = getJobHistoryService();
        if (historyService.getJobDAGInfo(jobId) == null) {
            historyService.storeJobInfo(jobId, restoreJobDAGInfo(jobImmutableInformation));
        }
        if (historyService.getFinishedJobStateStore().containsKey(jobId)) {
            return;
        }
        historyService.storeFinishedJobState(
                new JobHistoryService.JobState(
                        jobId,
                        jobImmutableInformation.getJobName(),
                        finalStatus,
                        jobImmutableInformation.getCreateTime(),
                        getJobStateTimestamp(jobId, JobStatus.SCHEDULED),
                        getJobStateTimestamp(jobId, finalStatus),
                        Collections.emptyMap(),
                        null));
    }

    private Long getJobStateTimestamp(long jobId, JobStatus status) {
        if (runningJobStateTimestampsIMap == null) {
            return null;
        }
        Long[] jobStateTimestamps = runningJobStateTimestampsIMap.get(jobId);
        if (jobStateTimestamps == null || jobStateTimestamps.length <= status.ordinal()) {
            return null;
        }
        return jobStateTimestamps[status.ordinal()];
    }

    private JobCleanupRecord createTerminalZombieCleanupRecord(
            long jobId, JobInfo jobInfo, JobStatus finalStatus) {
        return new JobCleanupRecord(
                jobInfo.getInitializationTimestamp(),
                finalStatus,
                collectTerminalZombieKeys(runningJobStateStore, jobId),
                collectTerminalZombieKeys(runningJobStateTimestampsIMap, jobId),
                System.currentTimeMillis());
    }

    private Set<Object> collectTerminalZombieKeys(JobStateStore store, long jobId) {
        if (store == null) {
            return Collections.emptySet();
        }
        return store.keys().stream()
                .filter(key -> belongsToJob(key, jobId))
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private Set<Object> collectTerminalZombieKeys(StateTimestampStateStore store, long jobId) {
        if (store == null) {
            return Collections.emptySet();
        }
        return store.keys().stream()
                .filter(key -> belongsToJob(key, jobId))
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private boolean belongsToJob(Object key, long jobId) {
        if (key instanceof Long) {
            return ((Long) key) == jobId;
        }
        if (key instanceof PipelineLocation) {
            return ((PipelineLocation) key).getJobId() == jobId;
        }
        if (key instanceof TaskGroupLocation) {
            return ((TaskGroupLocation) key).getJobId() == jobId;
        }
        if (key instanceof String) {
            return ((String) key).startsWith("checkpoint_state_" + jobId + "_");
        }
        return false;
    }

    /**
     * When TaskGroup ends, it is called by {@link TaskExecutionService} to notify JobMaster the
     * TaskGroup's state.
     */
    public void updateTaskExecutionState(TaskExecutionState taskExecutionState) {
        logger.info(
                String.format(
                        "Received task end from execution %s, state %s",
                        taskExecutionState.getTaskGroupLocation(),
                        taskExecutionState.getExecutionState()));
        TaskGroupLocation taskGroupLocation = taskExecutionState.getTaskGroupLocation();
        JobMaster runningJobMaster = runningJobMasterMap.get(taskGroupLocation.getJobId());

        if (runningJobMaster == null && !restoreAllJobFromMasterNodeSwitchFuture.isDone()) {
            // Restore still in progress, return early and let worker retry
            // This is acceptable because worker already has retry logic
            logger.info(
                    String.format(
                            "Job %s not found and restore still in progress, worker will retry",
                            taskGroupLocation.getJobId()));
            throw new JobRestoreInProgressException(
                    String.format(
                            "Job %s not running (restore in progress)",
                            taskGroupLocation.getJobId()));
        }
        if (runningJobMaster == null) {
            throw new JobNotFoundException(
                    String.format("Job %s not running", taskGroupLocation.getJobId()));
        }
        runningJobMaster.updateTaskExecutionState(taskExecutionState);
    }

    public void shutdown() {
        isActive = false;
        if (masterActiveListener != null) {
            masterActiveListener.shutdown();
        }
        if (metricsFetchExecutor != null) {
            metricsFetchExecutor.shutdownNow();
        }
        if (pipelineCleanupScheduler != null) {
            pipelineCleanupScheduler.shutdown();
        }
        clearCoordinatorService();
        awaitSchedulerTermination("master active listener", masterActiveListener);
        awaitSchedulerTermination("pipeline cleanup scheduler", pipelineCleanupScheduler);
    }

    /** return true if this node is a master node and the coordinator service init finished. */
    public boolean isCoordinatorActive() {
        return isActive;
    }

    public void failedTaskOnMemberRemoved(MembershipServiceEvent event) {
        Address lostAddress = event.getMember().getAddress();
        runningJobMasterMap.forEach(
                (aLong, jobMaster) -> {
                    jobMaster
                            .getPhysicalPlan()
                            .getPipelineList()
                            .forEach(
                                    subPlan -> {
                                        makeTasksFailed(
                                                subPlan.getCoordinatorVertexList(), lostAddress);
                                        makeTasksFailed(
                                                subPlan.getPhysicalVertexList(), lostAddress);
                                    });
                });
    }

    private void makeTasksFailed(
            @NonNull List<PhysicalVertex> physicalVertexList, @NonNull Address lostAddress) {
        physicalVertexList.forEach(
                physicalVertex -> {
                    Address deployAddress = physicalVertex.getCurrentExecutionAddress();
                    ExecutionState executionState = physicalVertex.getExecutionState();
                    if (null != deployAddress
                            && deployAddress.equals(lostAddress)
                            && (executionState.equals(ExecutionState.DEPLOYING)
                                    || executionState.equals(ExecutionState.RUNNING)
                                    || executionState.equals(ExecutionState.CANCELING))) {
                        TaskGroupLocation taskGroupLocation = physicalVertex.getTaskGroupLocation();
                        physicalVertex.updateStateByExecutionService(
                                new TaskExecutionState(
                                        taskGroupLocation,
                                        ExecutionState.FAILED,
                                        new JobException(
                                                String.format(
                                                        "The taskGroup(%s) deployed node(%s) offline",
                                                        taskGroupLocation, lostAddress))));
                    }
                });
    }

    public void memberRemoved(MembershipServiceEvent event) {
        if (isCoordinatorActive()) {
            this.getResourceManager().memberRemoved(event);
        }
        this.failedTaskOnMemberRemoved(event);
    }

    public void printExecutionInfo() {
        ThreadPoolStatus threadPoolStatus = getThreadPoolStatusMetrics();
        logger.info(
                StringFormatUtils.formatTable(
                        "CoordinatorService Thread Pool Status",
                        "activeCount",
                        threadPoolStatus.getActiveCount(),
                        "corePoolSize",
                        threadPoolStatus.getCorePoolSize(),
                        "maximumPoolSize",
                        threadPoolStatus.getMaximumPoolSize(),
                        "poolSize",
                        threadPoolStatus.getPoolSize(),
                        "completedTaskCount",
                        threadPoolStatus.getCompletedTaskCount(),
                        "taskCount",
                        threadPoolStatus.getTaskCount()));
    }

    public void printJobDetailInfo() {
        JobCounter jobCounter = getJobCountMetrics();
        logger.info(
                StringFormatUtils.formatTable(
                        "Job info detail",
                        "createdJobCount",
                        jobCounter.getCreatedJobCount(),
                        "pendingJobCount",
                        jobCounter.getPendingJobCount(),
                        "scheduledJobCount",
                        jobCounter.getScheduledJobCount(),
                        "runningJobCount",
                        jobCounter.getRunningJobCount(),
                        "failingJobCount",
                        jobCounter.getFailingJobCount(),
                        "failedJobCount",
                        jobCounter.getFailedJobCount(),
                        "cancellingJobCount",
                        jobCounter.getCancellingJobCount(),
                        "canceledJobCount",
                        jobCounter.getCanceledJobCount(),
                        "finishedJobCount",
                        jobCounter.getFinishedJobCount()));
    }

    public JobCounter getJobCountMetrics() {
        Map<JobStatus, Long> counts =
                jobHistoryService == null
                        ? Collections.emptyMap()
                        : jobHistoryService.getJobStatusCounts();
        return new JobCounter(
                counts.getOrDefault(JobStatus.CREATED, 0L),
                counts.getOrDefault(JobStatus.PENDING, 0L),
                counts.getOrDefault(JobStatus.SCHEDULED, 0L),
                counts.getOrDefault(JobStatus.RUNNING, 0L),
                counts.getOrDefault(JobStatus.FAILING, 0L),
                counts.getOrDefault(JobStatus.FAILED, 0L),
                counts.getOrDefault(JobStatus.CANCELING, 0L),
                counts.getOrDefault(JobStatus.CANCELED, 0L),
                counts.getOrDefault(JobStatus.FINISHED, 0L));
    }

    public ThreadPoolStatus getThreadPoolStatusMetrics() {
        ThreadPoolExecutor threadPoolExecutor = (ThreadPoolExecutor) executorService;

        long rejectionCount =
                ((ThreadPoolStatus.RejectionCountingHandler)
                                threadPoolExecutor.getRejectedExecutionHandler())
                        .getRejectionCount();
        long queueTaskSize = threadPoolExecutor.getQueue().size();
        return new ThreadPoolStatus(
                threadPoolExecutor.getActiveCount(),
                threadPoolExecutor.getCorePoolSize(),
                threadPoolExecutor.getMaximumPoolSize(),
                threadPoolExecutor.getPoolSize(),
                threadPoolExecutor.getCompletedTaskCount(),
                threadPoolExecutor.getTaskCount(),
                queueTaskSize,
                rejectionCount);
    }

    public ConnectorPackageService getConnectorPackageService() {
        if (connectorPackageService == null) {
            throw new SeaTunnelEngineException(
                    "The user is not configured to enable connector package service, can not get connector package service service from master node.");
        }
        return connectorPackageService;
    }

    public PendingJobsResponse getPendingJobs(Map<String, String> tags, Long jobId, int limit) {
        Collection<PendingJobInfo> allPendingJobs =
                new ArrayList<>(pendingJobQueue.getJobIdMap().values());

        List<PendingJobInfo> selectedJobs = new ArrayList<>();
        if (jobId != null) {
            PendingJobInfo pendingJobInfo = pendingJobQueue.getById(jobId);
            if (pendingJobInfo != null) {
                selectedJobs.add(pendingJobInfo);
            }
        } else {
            selectedJobs.addAll(allPendingJobs);
            selectedJobs.sort(Comparator.comparingLong(PendingJobInfo::getEnqueueTimestamp));
            if (limit > 0 && selectedJobs.size() > limit) {
                selectedJobs = new ArrayList<>(selectedJobs.subList(0, limit));
            }
        }

        ResourceManager resourceManager = getResourceManager();
        List<PendingJobDiagnostic> diagnostics = new ArrayList<>();
        for (PendingJobInfo jobInfo : selectedJobs) {
            PendingJobDiagnostic diagnostic = jobInfo.getLastSnapshot();
            if (diagnostic == null) {
                diagnostic =
                        PendingDiagnosticsCollector.collectJobDiagnostic(
                                jobInfo, tags, resourceManager);
                if (diagnostic != null) {
                    diagnostic.setCheckCount(jobInfo.getCheckTimes());
                }
            }
            if (diagnostic != null) {
                diagnostics.add(diagnostic);
            }
        }

        PendingJobsResponse response = new PendingJobsResponse();
        response.setPendingJobs(diagnostics);
        response.setClusterSnapshot(
                PendingDiagnosticsCollector.collectClusterSnapshot(resourceManager, tags));
        response.setQueueSummary(buildQueueSummary(allPendingJobs, diagnostics));
        return response;
    }

    private PendingQueueSummary buildQueueSummary(
            Collection<PendingJobInfo> pendingJobs, List<PendingJobDiagnostic> diagnostics) {
        PendingQueueSummary summary = new PendingQueueSummary();
        summary.setSize(pendingJobQueue.size());
        summary.setScheduleStrategy(scheduleStrategy.name());
        summary.setLackingTaskGroups(
                diagnostics.stream().mapToInt(PendingJobDiagnostic::getLackingTaskGroups).sum());

        if (!pendingJobs.isEmpty()) {
            summary.setOldestEnqueueTimestamp(
                    pendingJobs.stream()
                            .mapToLong(PendingJobInfo::getEnqueueTimestamp)
                            .min()
                            .orElse(0L));
            summary.setNewestEnqueueTimestamp(
                    pendingJobs.stream()
                            .mapToLong(PendingJobInfo::getEnqueueTimestamp)
                            .max()
                            .orElse(0L));
        }
        return summary;
    }

    public int getPendingJobCount() {
        return pendingJobQueue.getJobIdMap().size();
    }

    public long getRunningJobMetricsPartitionKeyCount() {
        return getMetricsSnapshotStateStore().activePartitionKeyCount();
    }

    public long getRunningJobMetricsTaskContextCount() {
        return getMetricsSnapshotStateStore().size();
    }

    public EngineConfig getEngineConfig() {
        return engineConfig;
    }

    @VisibleForTesting
    protected MetricsSnapshotStateStore getMetricsSnapshotStateStore() {
        return engineContext.getStateStores().metricsSnapshotStore();
    }

    @VisibleForTesting
    void runPendingPipelineCleanupOnce() {
        cleanupPendingPipelines();
    }

    @VisibleForTesting
    void runPendingJobCleanupOnce() {
        if (pendingJobCleanupIMap == null || pendingJobCleanupIMap.isEmpty()) {
            return;
        }
        for (Map.Entry<Long, JobCleanupRecord> entry : pendingJobCleanupIMap.entrySet()) {
            processPendingJobCleanup(entry.getKey(), entry.getValue());
        }
    }

    @VisibleForTesting
    public PeekBlockingQueue<PendingJobInfo> getPendingJobQueue() {
        return pendingJobQueue;
    }

    private void awaitSchedulerTermination(
            String schedulerName, ScheduledExecutorService scheduler) {
        if (scheduler == null) {
            return;
        }
        try {
            if (!scheduler.awaitTermination(20, TimeUnit.SECONDS)) {
                logger.warn(
                        String.format(
                                "%s did not terminate within 20 seconds, forcing shutdown.",
                                schedulerName));
                scheduler.shutdownNow();
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    logger.warn(
                            String.format(
                                    "%s did not terminate after forced shutdown.", schedulerName));
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.info(
                    String.format("Interrupted while waiting for %s to terminate.", schedulerName));
        }
    }
}
