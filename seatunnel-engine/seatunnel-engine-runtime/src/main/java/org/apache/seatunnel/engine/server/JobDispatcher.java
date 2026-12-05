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
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventHandler;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.tracing.MDCExecutorService;
import org.apache.seatunnel.api.tracing.MDCTracer;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.common.utils.StringFormatUtils;
import org.apache.seatunnel.engine.cluster.ClusterFailures;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.common.exception.JobExecutionException;
import org.apache.seatunnel.engine.common.exception.MissingJobException;
import org.apache.seatunnel.engine.common.exception.RestoringJobException;
import org.apache.seatunnel.engine.common.exception.SavepointException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.StateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.JobGraphs;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.dag.physical.TaskGroupVertex;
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
import org.apache.seatunnel.engine.server.master.JobController;
import org.apache.seatunnel.engine.server.master.JobHistory;
import org.apache.seatunnel.engine.server.master.JobHistory.JobState;
import org.apache.seatunnel.engine.server.master.cleanup.PendingJobCleanup;
import org.apache.seatunnel.engine.server.master.cleanup.PendingPipelineCleanup;
import org.apache.seatunnel.engine.server.metrics.JobMetricAggregates;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;
import org.apache.seatunnel.engine.server.resourcemanager.WorkerResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.OverviewInfo;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.service.jar.JobConnectorPackages;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.JobCounter;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ThreadPoolStatus;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;
import org.apache.seatunnel.engine.store.CleanupStateStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;
import org.apache.seatunnel.engine.store.event.EventBuffer;
import org.apache.seatunnel.engine.store.event.EventBufferFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import lombok.Getter;
import lombok.NonNull;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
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

/** Coordinates job submission, scheduling, recovery, and event reporting on the master node. */
public class JobDispatcher {
    private static final int PIPELINE_CLEANUP_INTERVAL_SECONDS = 60;
    private final SeaTunnelEngineContext engineContext;
    private final Logger logger;

    private volatile WorkerResourceManager resourceManager;

    /**
     * The current history view, returned by the Lombok getter including after coordinator teardown.
     * Closing the view only deregisters listeners; reads remain valid for requests already in
     * flight. Every activation constructs a fresh instance in {@link #initCoordinatorService()}.
     */
    @Getter private JobHistory jobHistoryService;

    /** Submitted job definitions and initialization timestamps used to recover a JobController. */
    private JobInfoStateStore<JobRegistration> runningJobInfoStore;

    /** Last known status for each job, pipeline, and task group. */
    private JobStateStore runningJobStateStore;

    /** Transition timestamps indexed by state ordinal for each job, pipeline, and task group. */
    private StateTimestampStateStore runningJobStateTimestampsStore;

    /**
     * key: job id; <br>
     * value: job master;
     */
    private final Map<Long, JobController> runningJobMasterMap = new ConcurrentHashMap<>();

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
    private final Set<JobController> schedulingJobMasters = ConcurrentHashMap.newKeySet();
    // Job ids currently reserved by a scheduler thread for evaluation under
    // pendingJobScheduleLock. reservePendingJobInfo adds; releasePendingJobInfo removes. Cleared
    // by clearCoordinatorService so a freshly-restored scheduler can re-reserve jobs after a
    // master flap.
    private final Set<Long> schedulingPendingJobIds = ConcurrentHashMap.newKeySet();

    /**
     * Worker slots allocated to each pipeline, including allocations handed off to a new leader.
     */
    private SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>
            ownedSlotProfilesStore;

    private CleanupStateStore<PipelineLocation, PendingPipelineCleanup> pendingPipelineCleanupStore;

    private CleanupStateStore<Long, PendingJobCleanup> pendingJobCleanupStore;

    /** If this node is a master node */
    private volatile boolean isActive = false;

    private ExecutorService executorService;
    private final ExecutorService metricsFetchExecutor;

    private final EngineMember seaTunnelServer;

    private final ScheduledExecutorService masterActiveListener;

    private final ScheduledExecutorService pipelineCleanupScheduler;

    private final EngineConfig engineConfig;

    private final ResourceManagerDeployment resourceManagerFactory;

    private JobConnectorPackages connectorPackageService;

    @Getter private EventProcessor eventProcessor;

    private PassiveCompletableFuture restoreAllJobFromMasterNodeSwitchFuture;

    private final boolean isWaitStrategy;

    private final ScheduleStrategy scheduleStrategy;

    private final AtomicBoolean coordinatorServiceCleared = new AtomicBoolean(false);

    public JobDispatcher(
            @NonNull EngineMember seaTunnelServer,
            @NonNull SeaTunnelEngineContext engineContext,
            EngineConfig engineConfig,
            ResourceManagerDeployment resourceManagerFactory) {
        this.engineContext = engineContext;
        this.engineConfig = engineConfig;
        this.resourceManagerFactory = resourceManagerFactory;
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

        this.seaTunnelServer = seaTunnelServer;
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
     * {@link JobController#run()}. Restored jobs rehydrate pipeline execution state before the new
     * master takes over execution.
     *
     * <p>If {@code scheduleEpoch} no longer matches {@link #pendingJobScheduleEpoch} when this
     * method finishes evaluating resources (because the node stepped down or master ownership
     * transferred), the job's {@link JobController} is interrupted, its entry is removed from the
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
        final JobController jobMaster = pendingJobInfo.getJobMaster();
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
                // Drop the poisoned PendingJobInfo from the queue: its JobController has been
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
                        }
                    });
        } finally {
            releasePendingJobInfo(pendingJobInfo);
        }
    }

    /**
     * Completes a pending job as failed before it ever enters the running phase.
     *
     * <p>This path is used when the scheduling strategy does not permit waiting for resources. At
     * this point no task has been deployed to workers, so the coordinator only needs to mark the
     * physical plan failed and complete the job future rather than execute full runtime teardown.
     */
    private void completeFailJob(JobController jobMaster) {
        // If the pending queue is not enabled and resources are insufficient, stop the task from
        // running
        JobResult jobResult =
                new JobResult(
                        JobStatus.FAILED,
                        ExceptionUtils.getMessage(new NoEnoughResourceException()));
        jobMaster.getPhysicalPlan().updateJobState(JobStatus.FAILED);
        jobMaster.getPhysicalPlan().completeJobEndFuture(jobResult);
        // wait job complete
        jobMaster.getJobMasterCompleteFuture().join();
        logger.info(
                String.format(
                        "The job %s is not running because the resources is not enough insufficient",
                        jobMaster.getJobId()));
    }

    private boolean jobMasterCompletedSuccessfully(
            JobController jobMaster, PendingSourceState state) {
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
            EventBuffer<Event> eventBuffer =
                    eventBufferFactory.create(ringBufferName, maxBufferCapacity);
            JobEventHttpReportHandler httpReportHandler =
                    new JobEventHttpReportHandler(
                            reportHttpEndpoint, reportHttpHeaders, eventBuffer);
            handlers.add(httpReportHandler);
        }

        if (stainTraceFileBasePath != null && !stainTraceFileBasePath.isEmpty()) {
            String ringBufferName = "zeta-stain-trace-file-event";
            int maxBufferCapacity = 2000;
            EventBuffer<Event> eventBuffer =
                    eventBufferFactory.create(ringBufferName, maxBufferCapacity);
            handlers.add(
                    new JobEventLocalFileHandler(
                            stainTraceFileBasePath,
                            Duration.ofSeconds(stainTraceFileFlushIntervalSeconds),
                            eventBuffer,
                            stainTraceFileMaxEventsPerFile,
                            (long) stainTraceFileMaxSizeMb * 1024 * 1024L));
            logger.info(
                    "StainTrace local file handler enabled, writing to: " + stainTraceFileBasePath);
        }

        logger.info("Loaded event handlers: " + handlers);
        return new JobEventProcessor(handlers);
    }

    public JobController getJobMaster(Long jobId) {
        PendingJobInfo pendingJobInfo = pendingJobQueue.getById(jobId);
        if (pendingJobInfo != null) {
            return pendingJobInfo.getJobMaster();
        }
        return runningJobMasterMap.get(jobId);
    }

    private void initCoordinatorService() {
        coordinatorServiceCleared.set(false);
        seaTunnelServer.acquireCoordinatorStores();
        runningJobInfoStore = engineContext.getStateStores().jobInfoStateStore();
        runningJobStateStore = engineContext.getStateStores().jobStateStore();
        runningJobStateTimestampsStore = engineContext.getStateStores().stateTimestampStateStore();
        ownedSlotProfilesStore = engineContext.getStateStores().slotProfileStateStore();
        pendingPipelineCleanupStore = engineContext.getStateStores().pipelineCleanupStateStore();
        pendingJobCleanupStore = engineContext.getStateStores().jobCleanupStateStore();
        // Never reuse the previous history view: teardown removes its listener registrations,
        // while requests already holding that view may still finish their reads.
        jobHistoryService =
                seaTunnelServer
                        .getMemberBindings()
                        .jobHistoryFactory()
                        .create(
                                runningJobStateStore,
                                pendingJobQueue.getJobIdMap(),
                                runningJobMasterMap,
                                engineContext.getStateStores().finishedJobStateStore(),
                                engineContext.getStateStores().finishedJobMetricsStore(),
                                engineContext.getStateStores().finishedJobDAGInfoStore(),
                                engineConfig.getHistoryJobExpireMinutes());
        eventProcessor =
                createJobEventProcessor(
                        engineConfig.getEventReportHttpApi(),
                        engineConfig.getEventReportHttpHeaders(),
                        engineConfig.getStainTraceFileBasePath(),
                        engineConfig.getStainTraceFileMaxEventsPerFile(),
                        engineConfig.getStainTraceFileMaxSizeMb(),
                        engineConfig.getStainTraceFileFlushIntervalSeconds(),
                        seaTunnelServer.getMemberBindings().eventBuffers());

        // If the user has configured the connector package service, create it  on the master node.
        ConnectorJarStorageConfig connectorJarStorageConfig =
                engineConfig.getConnectorJarStorageConfig();
        if (connectorJarStorageConfig.getEnable()) {
            connectorPackageService =
                    seaTunnelServer.getMemberBindings().connectorPackages(seaTunnelServer);
        }

        reschedulePendingJobCleanup();
        restoreAllJobFromMasterNodeSwitchFuture =
                new PassiveCompletableFuture(
                        CompletableFuture.runAsync(
                                this::restoreAllRunningJobFromMasterNodeSwitch, executorService));
    }

    private void reschedulePendingJobCleanup() {
        if (pendingJobCleanupStore == null || pendingJobCleanupStore.isEmpty()) {
            return;
        }
        for (Map.Entry<Long, PendingJobCleanup> entry : pendingJobCleanupStore.entrySet()) {
            schedulePendingJobCleanup(entry.getKey(), entry.getValue());
        }
    }

    private void cleanupPendingPipelines() {
        if (!isActive) {
            return;
        }
        CleanupStateStore<PipelineLocation, PendingPipelineCleanup> pendingCleanupStore =
                this.pendingPipelineCleanupStore;
        if (pendingCleanupStore == null || pendingCleanupStore.isEmpty()) {
            return;
        }

        try {
            for (Map.Entry<PipelineLocation, PendingPipelineCleanup> entry :
                    pendingCleanupStore.entrySet()) {
                processPendingPipelineCleanup(entry.getKey(), entry.getValue());
            }
        } catch (Throwable t) {
            if (ClusterFailures.isMemberInactive(t)) {
                logger.warn(
                        "Skip pending pipeline cleanup: member not active: "
                                + ExceptionUtils.getMessage(t));
            } else {
                logger.warn(
                        "Unexpected exception in pending pipeline cleanup: "
                                + ExceptionUtils.getMessage(t),
                        t);
            }
        }
    }

    @VisibleForTesting
    void processPendingPipelineCleanup(
            PipelineLocation pipelineLocation, PendingPipelineCleanup record) {
        if (pipelineLocation == null || record == null) {
            return;
        }
        CleanupStateStore<PipelineLocation, PendingPipelineCleanup> pendingCleanupStore =
                pendingPipelineCleanupStore;
        if (pendingCleanupStore == null) {
            return;
        }

        boolean locked = false;
        try {
            pendingCleanupStore.lock(pipelineLocation);
            locked = true;

            // entrySet() is a snapshot. Revalidate it while holding the same key lock used by
            // restore invalidation so an old execution round cannot clean a newer round.
            PendingPipelineCleanup currentRecord = pendingCleanupStore.get(pipelineLocation);
            if (!record.equals(currentRecord)) {
                return;
            }
            if (!shouldCleanup(record)) {
                removePendingCleanupRecord(pipelineLocation, record);
                return;
            }

            PipelineStatus currentStatus = getStoredPipelineStatus(pipelineLocation);
            if (currentStatus != null && !currentStatus.isEndState()) {
                return;
            }

            long now = System.currentTimeMillis();
            PendingPipelineCleanup updated = copy(record);
            updated.setLastAttemptTimeMillis(now);
            updated.setAttemptCount(record.getAttemptCount() + 1);

            if (!updated.isMetricsCleaned() && cleanupPipelineMetrics(pipelineLocation)) {
                updated.setMetricsCleaned(true);
            }

            Map<TaskGroupLocation, MemberEndpoint> taskGroups = updated.getTaskGroups();
            if (taskGroups != null && !taskGroups.isEmpty()) {
                for (Map.Entry<TaskGroupLocation, MemberEndpoint> taskGroup :
                        taskGroups.entrySet()) {
                    TaskGroupLocation taskGroupLocation = taskGroup.getKey();
                    if (updated.getCleanedTaskGroups() != null
                            && updated.getCleanedTaskGroups().contains(taskGroupLocation)) {
                        continue;
                    }
                    MemberEndpoint workerAddress = taskGroup.getValue();
                    if (workerAddress == null
                            || !seaTunnelServer
                                    .getClusterBackend()
                                    .containsMember(
                                            workerAddress.getHost(), workerAddress.getPort())) {
                        continue;
                    }
                    try {
                        seaTunnelServer
                                .getMemberBindings()
                                .clearTaskGroup(workerAddress, taskGroupLocation)
                                .get();
                        updated.getCleanedTaskGroups().add(taskGroupLocation);
                    } catch (Exception e) {
                        String message =
                                String.format(
                                        "%s clean TaskGroupContext failed: %s",
                                        taskGroupLocation, ExceptionUtils.getMessage(e));
                        if (ClusterFailures.isMemberInactive(e)) {
                            logger.warn(message);
                        } else {
                            logger.warn(message, e);
                        }
                    }
                }
            }

            boolean replaced = pendingCleanupStore.replace(pipelineLocation, record, updated);
            if (!replaced) {
                return;
            }
            if (updated.isCleaned()) {
                pendingCleanupStore.remove(pipelineLocation, updated);
            }
        } finally {
            if (locked) {
                pendingCleanupStore.unlock(pipelineLocation);
            }
        }
    }

    private void removePendingCleanupRecord(
            PipelineLocation pipelineLocation, PendingPipelineCleanup record) {
        try {
            pendingPipelineCleanupStore.remove(pipelineLocation, record);
        } catch (Exception e) {
            logger.warn(
                    String.format(
                            "Remove pending pipeline cleanup record failed: %s",
                            ExceptionUtils.getMessage(e)),
                    e);
        }
    }

    private boolean shouldCleanup(PendingPipelineCleanup record) {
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

    private PipelineStatus getStoredPipelineStatus(PipelineLocation pipelineLocation) {
        Object state =
                runningJobStateStore != null ? runningJobStateStore.get(pipelineLocation) : null;
        return state instanceof PipelineStatus ? (PipelineStatus) state : null;
    }

    private PendingPipelineCleanup copy(PendingPipelineCleanup record) {
        Map<TaskGroupLocation, MemberEndpoint> taskGroups = record.getTaskGroups();
        Set<TaskGroupLocation> cleanedTaskGroups =
                record.getCleanedTaskGroups() == null
                        ? new HashSet<>()
                        : new HashSet<>(record.getCleanedTaskGroups());
        return new PendingPipelineCleanup(
                record.getPipelineLocation(),
                record.getFinalStatus(),
                record.isSavepointEnd(),
                taskGroups,
                cleanedTaskGroups,
                record.isMetricsCleaned(),
                record.getCreateTimeMillis(),
                record.getLastAttemptTimeMillis(),
                record.getAttemptCount());
    }

    public void schedulePendingJobCleanup(long jobId, PendingJobCleanup record) {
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
                        processPendingJobCleanup(jobId, pendingJobCleanupStore.get(jobId));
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

    private void processPendingJobCleanup(long jobId, PendingJobCleanup record) {
        if (record == null || pendingJobCleanupStore == null) {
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

        JobRegistration currentJobInfo = runningJobInfoStore.get(jobId);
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
            JobRegistration latestJobInfo = runningJobInfoStore.get(jobId);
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

    private void removePendingJobCleanupRecord(long jobId, PendingJobCleanup record) {
        try {
            pendingJobCleanupStore.remove(jobId, record);
        } catch (Exception e) {
            logger.warn(
                    String.format(
                            "Remove pending job cleanup record failed for job %s: %s",
                            jobId, ExceptionUtils.getMessage(e)),
                    e);
        }
    }

    private boolean shouldCleanup(PendingJobCleanup record) {
        return record.getFinalStatus() != null && record.getFinalStatus().isEndState();
    }

    private boolean isCleanupDelayElapsed(PendingJobCleanup record) {
        long cleanupDueTime =
                record.getCreateTimeMillis() + engineConfig.getStateCleanupDelayMillis();
        return System.currentTimeMillis() >= cleanupDueTime;
    }

    private boolean isCleanupOwnedByCurrentJob(long jobId, PendingJobCleanup record) {
        return isCleanupOwnedByCurrentJob(runningJobInfoStore.get(jobId), jobId, record);
    }

    private boolean isCleanupOwnedByCurrentJob(
            JobRegistration currentJobInfo, long jobId, PendingJobCleanup record) {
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

    private void cleanupPendingJobStateMaps(PendingJobCleanup record) {
        removeKeys(runningJobStateStore, record.getStateKeys());
        removeKeys(runningJobStateTimestampsStore, record.getTimestampKeys());
    }

    private void removeKeys(StateStore<Object, ?> map, Set<Object> keys) {
        if (map == null || keys == null || keys.isEmpty()) {
            return;
        }
        keys.forEach(map::remove);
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
     * JobController}. Each restored job is re-enqueued as a pending job so it can re-enter the
     * normal scheduling path on the new master.
     */
    private void restoreAllRunningJobFromMasterNodeSwitch() {
        List<Map.Entry<Long, JobRegistration>> needRestoreFromMasterNodeSwitchJobs;
        try {
            needRestoreFromMasterNodeSwitchJobs =
                    RetryUtils.retryWithException(
                            () -> runningJobInfoStore.jobsForRecovery(runningJobMasterMap.keySet()),
                            new RetryUtils.RetryMaterial(
                                    EngineConfig.OPERATION_RETRY_TIME,
                                    true,
                                    ClusterFailures::isOperationRetryable,
                                    EngineConfig.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            throw new EngineOperationException(
                    "Failed to fetch stored running jobs during master switch restore", e);
        }
        if (needRestoreFromMasterNodeSwitchJobs.isEmpty()) {
            return;
        }
        // Pre-filter: clean up terminal-state zombie jobs immediately before waiting for workers.
        // Zombies do not need a worker — they only need their stored state cleaned up. Processing
        // them here avoids
        // blocking zombie cleanup behind the worker-wait loop.
        Iterator<Map.Entry<Long, JobRegistration>> zombieIterator =
                needRestoreFromMasterNodeSwitchJobs.iterator();
        while (zombieIterator.hasNext()) {
            Map.Entry<Long, JobRegistration> entry = zombieIterator.next();
            Object jobState;
            try {
                jobState =
                        RetryUtils.retryWithException(
                                () -> runningJobStateStore.get(entry.getKey()),
                                new RetryUtils.RetryMaterial(
                                        EngineConfig.OPERATION_RETRY_TIME,
                                        true,
                                        ClusterFailures::isOperationRetryable,
                                        EngineConfig.OPERATION_RETRY_SLEEP));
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
                throw new EngineOperationException("wait worker register error", e);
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
                                                                "Failed to restore a job after the coordinator changed",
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
            throw new EngineOperationException(e);
        }
    }

    /**
     * Recreates a single {@link JobController} from distributed metadata after an active-master
     * switch.
     *
     * <p>If the shared runtime state for the job has already disappeared, the stale {@link
     * JobRegistration} entry is removed and restore stops. Otherwise a new {@link JobController} is
     * initialized in restart mode and re-enqueued as {@link PendingSourceState#RESTORE}, allowing
     * the job to reuse the standard pending-job scheduling flow on the new master.
     *
     * @param jobId restored job identifier
     * @param jobInfo distributed immutable job metadata captured before the master switch
     */
    private void restoreJobFromMasterActiveSwitch(
            @NonNull Long jobId, @NonNull JobRegistration jobInfo) {
        Object jobState;
        try {
            jobState =
                    RetryUtils.retryWithException(
                            () -> runningJobStateStore.get(jobId),
                            new RetryUtils.RetryMaterial(
                                    EngineConfig.OPERATION_RETRY_TIME,
                                    true,
                                    ClusterFailures::isOperationRetryable,
                                    EngineConfig.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            throw new EngineOperationException(
                    String.format("Job id %s restore failed, can not get job state", jobId), e);
        }
        if (jobState == null) {
            runningJobInfoStore.remove(jobId);
            return;
        }
        if (jobState instanceof JobStatus && ((JobStatus) jobState).isEndState()) {
            PendingJobCleanup cleanupRecord =
                    pendingJobCleanupStore != null ? pendingJobCleanupStore.get(jobId) : null;
            if (cleanupRecord != null) {
                schedulePendingJobCleanup(jobId, cleanupRecord);
            } else {
                cleanupTerminalZombieJob(jobId, jobInfo, (JobStatus) jobState);
            }
            return;
        }

        JobController jobMaster =
                seaTunnelServer
                        .getMemberBindings()
                        .createJobController(
                                jobId,
                                jobInfo.deploymentBytes(),
                                MDCTracer.tracing(jobId, executorService),
                                getResourceManager(),
                                getJobHistoryService(),
                                engineContext.getStateStores(),
                                engineConfig,
                                seaTunnelServer);

        try {
            jobMaster.init(jobInfo.getInitializationTimestamp(), true);
        } catch (Exception e) {
            throw new EngineOperationException(String.format("Job id %s init failed", jobId), e);
        }

        PendingJobInfo pendingJobInfo = new PendingJobInfo(PendingSourceState.RESTORE, jobMaster);
        try {
            pendingJobQueue.put(pendingJobInfo);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EngineOperationException(
                    String.format(
                            "Job id %s restore interrupted while entering pending queue", jobId),
                    e);
        }
        jobMaster.getPhysicalPlan().updateJobState(JobStatus.PENDING);
        logger.info(String.format("The restore job enter pending queue, JobId: %s", jobId));
    }

    private void cleanupTerminalZombieJob(
            long jobId, JobRegistration jobInfo, JobStatus finalStatus) {
        JobDeployment jobImmutableInformation = restoreJobImmutableInformation(jobInfo);
        cleanupTerminalZombieCheckpointIfNecessary(jobId, jobImmutableInformation, finalStatus);
        persistTerminalZombieHistoryIfNecessary(jobId, jobImmutableInformation, finalStatus);
        cleanupPendingJobStateMaps(createTerminalZombieCleanupRecord(jobId, jobInfo, finalStatus));
        runningJobInfoStore.remove(jobId);
    }

    private void cleanupPendingJobStateForRestore(long jobId, PendingJobCleanup record) {
        removeKeys(runningJobStateStore, record.getStateKeys());
        removeKeys(runningJobStateTimestampsStore, record.getTimestampKeys());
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
        CleanupStateStore<PipelineLocation, PendingPipelineCleanup> pendingCleanupStore =
                pendingPipelineCleanupStore;
        if (pendingCleanupStore == null || pendingCleanupStore.isEmpty()) {
            return;
        }
        for (Map.Entry<PipelineLocation, PendingPipelineCleanup> entry :
                pendingCleanupStore.entrySet()) {
            PipelineLocation pipelineLocation = entry.getKey();
            if (pipelineLocation == null) {
                continue;
            }
            boolean locked = false;
            try {
                pendingCleanupStore.lock(pipelineLocation);
                locked = true;
                PendingPipelineCleanup currentRecord = pendingCleanupStore.get(pipelineLocation);
                boolean sameJob =
                        pipelineLocation.getJobId() == jobId
                                || (currentRecord != null
                                        && currentRecord.getPipelineLocation() != null
                                        && currentRecord.getPipelineLocation().getJobId() == jobId);
                if (sameJob) {
                    pendingCleanupStore.remove(pipelineLocation);
                }
            } finally {
                if (locked) {
                    pendingCleanupStore.unlock(pipelineLocation);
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
     * reserved (interrupt its JobController and drop it from {@code pendingJobQueue}) even though
     * this node never actually lost master ownership. Because no {@code clearCoordinatorService()}
     * ran, {@code restoreAllRunningJobFromMasterNodeSwitch} is never triggered to rebuild that
     * entry, so the job would be silently lost. Epoch changes must therefore only ever come from a
     * real activation or a real step-down.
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
     * <p>This method interrupts locally owned {@link JobController} instances, optionally clears
     * queued pending jobs for wait-based scheduling, and shuts down local services such as the
     * executor, resource manager, and event processor. It does not delete distributed job metadata
     * that a new active master needs for takeover recovery.
     */
    public synchronized void clearCoordinatorService() {
        isActive = false;
        if (!coordinatorServiceCleared.compareAndSet(false, true)) {
            return;
        }
        if (connectorPackageService != null) {
            connectorPackageService.close();
            connectorPackageService = null;
        }
        seaTunnelServer.releaseCoordinatorStores();
        // Capture the service owned by the coordinator generation being cleared before shutdown
        // waits, so a concurrent re-activation during node shutdown does not make this cleanup
        // close listeners that belong to a later generation.
        JobHistory closingJobHistoryService = jobHistoryService;
        pendingJobScheduleEpoch.incrementAndGet();
        schedulingJobMasters.forEach(JobController::interrupt);
        schedulingJobMasters.clear();
        schedulingPendingJobIds.clear();
        pendingJobQueue.release();
        // interrupt all JobController
        runningJobMasterMap.values().forEach(JobController::interrupt);
        // Interrupt and discard every JobController currently sitting in pendingJobQueue. This is
        // intentionally unconditional (not gated on isWaitStrategy): every entry in
        // pendingJobQueue corresponds to a JobRegistration already persisted in
        // runningJobInfoStore, so
        // clearCoordinatorService can safely drop the local queue copy. Restore on the next
        // activation will rebuild PendingJobInfo entries from runningJobInfoStore via
        // restoreAllRunningJobFromMasterNodeSwitch, producing a single fresh JobController per job
        // id. Leaving the stale PendingJobInfo in the queue (the pre-fix behavior for
        // REJECT strategy) caused an interrupted JobController's permanently-poisoned
        // jobMasterCompleteFuture to be picked by the next-epoch scheduler and led to duplicate
        // physicalPlan.startJob() invocations for the same job id.
        pendingJobQueue
                .getJobIdMap()
                .values()
                .forEach(
                        pendingJobInfo -> {
                            JobController jobMaster = pendingJobInfo.getJobMaster();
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

        // The finished-job stores are cluster-wide, so the expiration listeners registered by the
        // current JobHistory are not released automatically when this node leaves the
        // active master role. Deregister them here, otherwise repeated master role switches
        // accumulate stale listeners that keep old service instances reachable and duplicate
        // finished-job expiration side effects. The instance itself is kept because read paths
        // may still use it until a new active master creates a fresh one.
        if (closingJobHistoryService != null) {
            closingJobHistoryService.close();
        }

        WorkerResourceManager manager = resourceManager;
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
            throw new EngineOperationException("close event processor error", e);
        }
    }

    /** Lazy load for resource manager */
    public WorkerResourceManager getResourceManager() {
        if (resourceManager == null) {
            synchronized (this) {
                if (resourceManager == null) {
                    WorkerResourceManager manager =
                            seaTunnelServer
                                    .getMemberBindings()
                                    .createResourceManager(engineConfig, resourceManagerFactory);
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
    public WorkerResourceManager getInitializedResourceManager() {
        return resourceManager;
    }

    /** Schedules an encoded job after checking for an existing submission with the same ID. */
    public PassiveCompletableFuture<Void> submitDeployment(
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
                    JobController jobMaster = null;
                    JobRegistration submittedJobInfo = null;
                    try {
                        JobDeployment submittedJobImmutableInformation =
                                deserializeJobImmutableInformation(jobImmutableInformation);
                        validateCheckpointRestoreSourceJobIsTerminal(
                                submittedJobImmutableInformation, jobId);
                        if (isStartWithSavePoint) {
                            cleanupPendingPipelineCleanupForRestore(jobId);
                        }
                        PendingJobCleanup pendingCleanupRecord =
                                pendingJobCleanupStore != null
                                        ? pendingJobCleanupStore.get(jobId)
                                        : null;
                        if (pendingCleanupRecord != null
                                && isCleanupOwnedByCurrentJob(jobId, pendingCleanupRecord)) {
                            if (isStartWithSavePoint) {
                                cleanupPendingJobStateForRestore(jobId, pendingCleanupRecord);
                            } else {
                                throw new JobExecutionException(
                                        String.format(
                                                "The job id %s is waiting for terminal state cleanup, please retry later.",
                                                jobId));
                            }
                        }

                        jobMaster =
                                seaTunnelServer
                                        .getMemberBindings()
                                        .createJobController(
                                                jobId,
                                                jobImmutableInformation,
                                                mdcExecutorService,
                                                getResourceManager(),
                                                getJobHistoryService(),
                                                engineContext.getStateStores(),
                                                engineConfig,
                                                seaTunnelServer);
                        if (!isStartWithSavePoint
                                && getJobHistoryService().getJobMetrics(jobId)
                                        != JobMetrics.empty()) {
                            throw new JobExecutionException(
                                    String.format(
                                            "The job id %s has already been submitted and is not starting with a savepoint.",
                                            jobId));
                        }
                        long initializationTimestamp = System.currentTimeMillis();
                        submittedJobInfo =
                                seaTunnelServer
                                        .getMemberBindings()
                                        .registerDeployment(
                                                initializationTimestamp, jobImmutableInformation);
                        runningJobInfoStore.put(jobId, submittedJobInfo);
                        jobMaster.init(initializationTimestamp, false);
                        // Initialize the JobController and add it to the pendingJobQueue, ensuring
                        // that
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
                        jobSubmitFuture.completeExceptionally(new JobExecutionException(errorMsg));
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
            JobDeployment jobImmutableInformation, long destinationJobId) {
        CheckpointRestoreValidator.validate(
                jobImmutableInformation, destinationJobId, this::resolveSourceJobStatusForRestore);
    }

    private JobDeployment deserializeJobImmutableInformation(byte[] jobImmutableInformation) {
        return seaTunnelServer
                .getMemberBindings()
                .payloadCodec()
                .decode(jobImmutableInformation, JobDeployment.class, null);
    }

    private JobStatus resolveSourceJobStatusForRestore(long sourceJobId) {
        if (pendingJobQueue.contains(sourceJobId)) {
            return JobStatus.PENDING;
        }
        JobController runningSourceJobMaster = runningJobMasterMap.get(sourceJobId);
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
            SavepointException exception =
                    new SavepointException(
                            "The job with id '" + jobId + "' not running, save point failed");
            logger.warn(exception.getMessage(), exception);
            voidCompletableFuture.completeExceptionally(exception);
        } else {
            voidCompletableFuture =
                    new PassiveCompletableFuture<>(
                            CompletableFuture.supplyAsync(
                                    () -> {
                                        JobController runningJobMaster =
                                                runningJobMasterMap.get(jobId);
                                        if (!runningJobMaster.savePoint().join()) {
                                            throw new SavepointException(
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
        JobController runningJobMaster = getJobMaster(jobId);
        if (runningJobMaster == null) {
            // Run the store lookup off the member RPC thread.
            CompletableFuture<JobHistory.JobState> jobStateFuture =
                    CompletableFuture.supplyAsync(
                            () -> jobHistoryService.getJobDetailState(jobId), executorService);
            JobHistory.JobState jobState = null;
            try {
                jobState = jobStateFuture.get();
            } catch (Exception e) {
                throw new EngineOperationException("get job state error", e);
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
        JobController runningJobMaster = getJobMaster(jobId);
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
        JobController runningJobMaster = getJobMaster(jobId);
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
        JobController runningJobMaster = runningJobMasterMap.get(jobId);
        if (runningJobMaster == null) {
            return resolveHistoryStatus(jobHistoryService.getJobDetailState(jobId));
        }
        JobStatus jobStatus = runningJobMaster.getJobStatus();
        if (jobStatus == null) {
            return resolveHistoryStatus(jobHistoryService.getFinishedJobStateStore().get(jobId));
        }
        return jobStatus;
    }

    static JobStatus resolveHistoryStatus(JobHistory.JobState jobState) {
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
        JobController runningJobMaster = runningJobMasterMap.get(jobId);
        if (runningJobMaster == null) {
            return jobHistoryService.getJobMetrics(jobId);
        }
        JobMetrics jobMetrics =
                JobMetricAggregates.toJobMetrics(
                        runningJobMaster.getCurrJobMetrics(),
                        engineContext.getMemberBindings().workerMetrics());
        JobMetrics jobMetricsImap = jobHistoryService.getJobMetrics(jobId);
        return jobMetricsImap != JobMetrics.empty() ? jobMetricsImap.merge(jobMetrics) : jobMetrics;
    }

    public Map<Long, JobMetrics> getRunningJobMetrics() {
        final Set<Long> runningJobIds = runningJobMasterMap.keySet();
        Set<MemberEndpoint> addresses =
                collectRunningWorkerAddresses(ownedSlotProfilesStore, runningJobIds);

        List<RawJobMetrics> metrics = new ArrayList<>();

        addresses.forEach(
                address -> {
                    try {
                        RawJobMetrics rawJobMetrics =
                                engineContext
                                        .getMemberBindings()
                                        .workerMetrics()
                                        .jobs(address, runningJobIds, null)
                                        .get();
                        if (rawJobMetrics != null) {
                            metrics.add(rawJobMetrics);
                        }
                    } catch (Exception e) {
                        if (!ClusterFailures.isMemberInactive(e)) {
                            throw new SeaTunnelException(e.getMessage());
                        }
                        logger.warn(
                                String.format(
                                        "get metrics with exception: %s.",
                                        ExceptionUtils.getMessage(e)));
                    }
                });

        Map<Long, JobMetrics> longJobMetricsMap =
                JobMetricAggregates.toJobMetricsMap(
                        metrics, engineContext.getMemberBindings().workerMetrics());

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

        Set<MemberEndpoint> addresses =
                collectRunningWorkerAddresses(ownedSlotProfilesStore, runningJobIds);

        List<RawJobMetrics> metrics = new ArrayList<>();
        for (MemberEndpoint address : addresses) {
            try {
                RawJobMetrics rawJobMetrics =
                        engineContext
                                .getMemberBindings()
                                .workerMetrics()
                                .jobs(address, runningJobIds, metricNamePrefixes)
                                .get(timeoutMs, TimeUnit.MILLISECONDS);
                if (rawJobMetrics != null) {
                    metrics.add(rawJobMetrics);
                }
            } catch (TimeoutException e) {
                logger.warn(String.format("get metrics timeout from worker %s", address));
            } catch (Exception e) {
                logMetricsFailure(address, e);
            }
        }

        Map<Long, JobMetrics> longJobMetricsMap =
                JobMetricAggregates.toJobMetricsMap(
                        metrics, engineContext.getMemberBindings().workerMetrics());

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

        Set<MemberEndpoint> addresses =
                collectRunningWorkerAddresses(ownedSlotProfilesStore, runningJobIds);
        if (addresses.isEmpty()) {
            return Collections.emptyList();
        }
        long budgetMs = Math.max(0L, timeoutMs);
        if (budgetMs == 0L) {
            return Collections.emptyList();
        }

        List<Callable<RawJobMetrics>> tasks = new ArrayList<>(addresses.size());
        for (MemberEndpoint address : addresses) {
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
    static Set<MemberEndpoint> collectRunningWorkerAddresses(
            Map<PipelineLocation, Map<TaskGroupLocation, SlotAllocation>> ownedSlotProfiles,
            Set<Long> runningJobIds) {
        if (ownedSlotProfiles == null || runningJobIds == null || runningJobIds.isEmpty()) {
            return Collections.emptySet();
        }
        return collectRunningWorkerAddresses(ownedSlotProfiles.entrySet(), runningJobIds);
    }

    static Set<MemberEndpoint> collectRunningWorkerAddresses(
            SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>
                    ownedSlotProfiles,
            Set<Long> runningJobIds) {
        if (ownedSlotProfiles == null || runningJobIds == null || runningJobIds.isEmpty()) {
            return Collections.emptySet();
        }
        return collectRunningWorkerAddresses(ownedSlotProfiles.entrySet(), runningJobIds);
    }

    private static Set<MemberEndpoint> collectRunningWorkerAddresses(
            Iterable<? extends Map.Entry<PipelineLocation, Map<TaskGroupLocation, SlotAllocation>>>
                    ownedSlotProfiles,
            Set<Long> runningJobIds) {

        Set<MemberEndpoint> addresses = new HashSet<>();
        // Realtime metrics polling can start before coordinator state is fully initialized.
        for (Map.Entry<PipelineLocation, Map<TaskGroupLocation, SlotAllocation>> entry :
                ownedSlotProfiles) {
            PipelineLocation pipelineLocation = entry.getKey();
            Map<TaskGroupLocation, SlotAllocation> pipelineOwnedSlotProfiles = entry.getValue();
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
                                        && ownedSlotProfile.workerEndpoint() != null) {
                                    addresses.add(ownedSlotProfile.workerEndpoint());
                                }
                            });
        }
        return addresses;
    }

    private RawJobMetrics fetchRawMetricsFromWorker(
            MemberEndpoint address,
            Set<Long> runningJobIds,
            String[] metricNamePrefixes,
            long timeoutMs) {
        try {
            if (address == null) {
                return null;
            }
            return engineContext
                    .getMemberBindings()
                    .workerMetrics()
                    .jobs(address, runningJobIds, metricNamePrefixes)
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            logger.warn(String.format("get metrics timeout from worker %s", address));
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (Exception e) {
            logMetricsFailure(address, e);
            return null;
        }
    }

    private void logMetricsFailure(MemberEndpoint address, Exception failure) {
        if (ClusterFailures.isMemberInactive(failure)) {
            logger.warn(
                    String.format(
                            "get metrics with exception: %s.", ExceptionUtils.getMessage(failure)));
        } else {
            logger.warn(
                    String.format(
                            "get metrics from worker %s failed: %s",
                            address, ExceptionUtils.getMessage(failure)));
        }
    }

    public JobDAGInfo getJobInfo(long jobId) {
        JobDAGInfo jobInfo = jobHistoryService.getJobDAGInfo(jobId);
        if (jobInfo != null) {
            return jobInfo;
        }

        JobController runningJobMaster = runningJobMasterMap.get(jobId);
        if (runningJobMaster != null) {
            return runningJobMaster.getJobDAGInfo();
        }

        PendingJobInfo pendingJobInfo = pendingJobQueue.getById(jobId);
        if (pendingJobInfo != null) {
            return pendingJobInfo.getJobMaster().getJobDAGInfo();
        }

        JobRegistration runningJobInfo = runningJobInfoStore.get(jobId);
        if (runningJobInfo != null) {
            return restoreJobDAGInfo(runningJobInfo);
        }

        throw new MissingJobException(String.format("Job %s not found", jobId));
    }

    private JobDAGInfo restoreJobDAGInfo(JobRegistration jobInfo) {
        JobDeployment jobImmutableInformation = restoreJobImmutableInformation(jobInfo);
        return restoreJobDAGInfo(jobImmutableInformation);
    }

    private JobDAGInfo restoreJobDAGInfo(JobDeployment jobImmutableInformation) {
        ClassLoaderService classLoaderService = seaTunnelServer.getClassLoaderService();
        JobGraph<?, ?> logicalDag =
                JobGraphs.restoreLogicalDag(
                        jobImmutableInformation,
                        seaTunnelServer.getMemberBindings().payloadCodec(),
                        classLoaderService);
        MemberEndpoint coordinator = seaTunnelServer.getClusterBackend().coordinatorEndpoint();
        if (coordinator == null) {
            throw seaTunnelServer
                    .getClusterBackend()
                    .coordinatorUnavailable("No active SeaTunnel coordinator");
        }
        return JobGraphs.getJobDAGInfo(
                logicalDag,
                jobImmutableInformation,
                engineConfig,
                true,
                new ExecutionAddress(coordinator.getHost(), coordinator.getPort()),
                new HashSet<>());
    }

    private JobDeployment restoreJobImmutableInformation(JobRegistration jobInfo) {
        return deserializeJobImmutableInformation(jobInfo.deploymentBytes());
    }

    private void cleanupTerminalZombieCheckpointIfNecessary(
            long jobId, JobDeployment jobImmutableInformation, JobStatus finalStatus) {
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

    private boolean shouldRetainCheckpointAfterJobCancelled(JobDeployment jobImmutableInformation) {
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

    private boolean isCheckpointEnabled(JobSettings jobConfig) {
        if (jobConfig == null) {
            return true;
        }
        return jobConfig.getJobContext().getJobMode() != BATCH
                || jobConfig.getEnvOptions().containsKey(CHECKPOINT_INTERVAL.key());
    }

    private void persistTerminalZombieHistoryIfNecessary(
            long jobId, JobDeployment jobImmutableInformation, JobStatus finalStatus) {
        JobHistory historyService = getJobHistoryService();
        if (historyService.getJobDAGInfo(jobId) == null) {
            historyService.storeJobInfo(jobId, restoreJobDAGInfo(jobImmutableInformation));
        }
        if (historyService.getFinishedJobStateStore().containsKey(jobId)) {
            return;
        }
        historyService.storeFinishedJobState(
                historyService.createJobState(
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
        if (runningJobStateTimestampsStore == null) {
            return null;
        }
        Long[] jobStateTimestamps = runningJobStateTimestampsStore.get(jobId);
        if (jobStateTimestamps == null || jobStateTimestamps.length <= status.ordinal()) {
            return null;
        }
        return jobStateTimestamps[status.ordinal()];
    }

    private PendingJobCleanup createTerminalZombieCleanupRecord(
            long jobId, JobRegistration jobInfo, JobStatus finalStatus) {
        return new PendingJobCleanup(
                jobInfo.getInitializationTimestamp(),
                finalStatus,
                collectTerminalZombieKeys(
                        runningJobStateStore == null ? null : runningJobStateStore.keys(), jobId),
                collectTerminalZombieKeys(
                        runningJobStateTimestampsStore == null
                                ? null
                                : runningJobStateTimestampsStore.keys(),
                        jobId),
                System.currentTimeMillis());
    }

    private Set<Object> collectTerminalZombieKeys(Set<Object> keys, long jobId) {
        if (keys == null) {
            return Collections.emptySet();
        }
        return keys.stream()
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
     * When TaskGroup ends, it is called by {@link WorkerTaskExecutor} to notify JobController the
     * TaskGroup's state.
     */
    public void updateTaskExecutionState(TaskExecutionState taskExecutionState) {
        logger.info(
                String.format(
                        "Received task end from execution %s, state %s",
                        taskExecutionState.getTaskGroupLocation(),
                        taskExecutionState.getExecutionState()));
        TaskGroupLocation taskGroupLocation = taskExecutionState.getTaskGroupLocation();
        JobController runningJobMaster = runningJobMasterMap.get(taskGroupLocation.getJobId());

        if (runningJobMaster == null && !restoreAllJobFromMasterNodeSwitchFuture.isDone()) {
            // Restore still in progress, return early and let worker retry
            // This is acceptable because worker already has retry logic
            logger.info(
                    String.format(
                            "Job %s not found and restore still in progress, worker will retry",
                            taskGroupLocation.getJobId()));
            throw new RestoringJobException(
                    String.format(
                            "Job %s not running (restore in progress)",
                            taskGroupLocation.getJobId()));
        }
        if (runningJobMaster == null) {
            throw new MissingJobException(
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

    protected void failedTaskOnMemberRemoved(MemberEndpoint lostAddress) {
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
            @NonNull List<TaskGroupVertex> physicalVertexList,
            @NonNull MemberEndpoint lostAddress) {
        physicalVertexList.forEach(
                physicalVertex -> {
                    MemberEndpoint deployAddress = physicalVertex.executionEndpoint();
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
                                        new JobExecutionException(
                                                String.format(
                                                        "The taskGroup(%s) deployed node(%s) offline",
                                                        taskGroupLocation, lostAddress))));
                    }
                });
    }

    /** Releases the departed worker's slots and fails active task groups assigned to it. */
    public void memberRemoved(MemberEndpoint endpoint) {
        if (isCoordinatorActive()) {
            getResourceManager().memberRemoved(endpoint);
        }
        failedTaskOnMemberRemoved(endpoint);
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

    public JobConnectorPackages getConnectorPackageService() {
        if (connectorPackageService == null) {
            throw new EngineOperationException(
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

        WorkerResourceManager resourceManager = getResourceManager();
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

    /**
     * Collects worker capacity for the requested tags and the job counts for this coordinator.
     * Worker registrations, the pending queue and job history are sampled independently.
     *
     * @param tags worker attributes to match, or null or empty to include every worker
     * @return current capacity and job counts for the cluster overview
     */
    public OverviewInfo getOverviewInfo(Map<String, String> tags) {
        WorkerResourceManager resources = getResourceManager();
        OverviewInfo overview = new OverviewInfo();
        int assigned = resources.assignedSlots(tags).size();
        int available = resources.unassignedSlots(tags).size();
        overview.setTotalSlot(assigned + available);
        overview.setUnassignedSlot(available);
        overview.setWorkers(resources.workerCount(tags));
        overview.setPendingJobs(getPendingJobCount());
        overview.setRunningJobs(
                engineContext.getStateStores().jobInfoStateStore().keys().stream()
                        .filter(this::shouldShowAsRunningJob)
                        .count());

        long failed = 0;
        long cancelled = 0;
        long finished = 0;
        for (JobState state : engineContext.getStateStores().finishedJobStateStore().values()) {
            switch (state.getJobStatus()) {
                case FAILED:
                    failed++;
                    break;
                case CANCELED:
                    cancelled++;
                    break;
                case FINISHED:
                    finished++;
                    break;
                default:
                    break;
            }
        }
        overview.setFailedJobs(failed);
        overview.setCancelledJobs(cancelled);
        overview.setFinishedJobs(finished);
        return overview;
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
        if (pendingJobCleanupStore == null || pendingJobCleanupStore.isEmpty()) {
            return;
        }
        for (Map.Entry<Long, PendingJobCleanup> entry : pendingJobCleanupStore.entrySet()) {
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
