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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.exception.JobException;
import org.apache.seatunnel.engine.common.exception.JobFailedException;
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
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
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
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;
import org.apache.seatunnel.engine.server.master.ownership.TaskGroupOwnershipChecker;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.JobCounter;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ThreadPoolStatus;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.ringbuffer.Ringbuffer;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.Getter;
import lombok.NonNull;

import java.util.ArrayList;
import java.util.Arrays;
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
import java.util.UUID;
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
    private final NodeEngineImpl nodeEngine;
    private final SeaTunnelEngineContext engineContext;
    private final ILogger logger;

    private volatile ResourceManager resourceManager;

    /**
     * The current history view, returned by the Lombok getter including after coordinator teardown.
     * Closing the view only deregisters listeners; reads remain valid for requests already in
     * flight. Every activation constructs a fresh instance in {@link #initCoordinatorService()}.
     */
    @Getter private JobHistoryService jobHistoryService;

    /** One durable registration per job ID, shared across coordinator activations. */
    private IMap<Long, JobInfo> runningJobInfoIMap;

    // A new registration is visible before init publishes the job state. A concurrent duplicate
    // must not hide the previous master's registration from the one-time recovery scan.
    private final Map<Long, Long> initializingRegistrations = new ConcurrentHashMap<>();

    /**
     * IMap key is one of jobId {@link
     * org.apache.seatunnel.engine.server.dag.physical.PipelineLocation} and {@link
     * org.apache.seatunnel.engine.server.execution.TaskGroupLocation}
     *
     * <p>The value of IMap is one of {@link JobStatus} {@link PipelineStatus} {@link
     * org.apache.seatunnel.engine.server.execution.ExecutionState}
     *
     * <p>This IMap is used to recovery runningJobStateIMap in JobMaster when a new master node
     * active
     */
    private IMap<Object, Object> runningJobStateIMap;

    /**
     * IMap key is one of jobId {@link
     * org.apache.seatunnel.engine.server.dag.physical.PipelineLocation} and {@link
     * org.apache.seatunnel.engine.server.execution.TaskGroupLocation}
     *
     * <p>The value of IMap is one of {@link
     * org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan} stateTimestamps {@link
     * org.apache.seatunnel.engine.server.dag.physical.SubPlan} stateTimestamps {@link
     * org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex} stateTimestamps
     *
     * <p>This IMap is used to recovery runningJobStateTimestampsIMap in JobMaster when a new master
     * node active
     */
    private IMap<Object, Long[]> runningJobStateTimestampsIMap;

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
     * <p>This IMap is used to recovery ownedSlotProfilesIMap in JobMaster when a new master node
     * active
     */
    private IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap;

    private IMap<PipelineLocation, PipelineCleanupRecord> pendingPipelineCleanupIMap;

    private IMap<Long, JobCleanupRecord> pendingJobCleanupIMap;

    /** If this node is a master node */
    private volatile boolean isActive = false;

    private ExecutorService executorService;
    private final ExecutorService metricsFetchExecutor;

    private final SeaTunnelServer seaTunnelServer;

    private final ScheduledExecutorService masterActiveListener;

    private final ScheduledExecutorService pipelineCleanupScheduler;

    private final EngineConfig engineConfig;

    private final ResourceManagerFactory resourceManagerFactory;

    private ConnectorPackageService connectorPackageService;

    @Getter private EventProcessor eventProcessor;

    private volatile PassiveCompletableFuture restoreAllJobFromMasterNodeSwitchFuture;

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
        this.nodeEngine = nodeEngine;
        this.engineContext = engineContext;
        this.engineConfig = engineConfig;
        this.resourceManagerFactory = resourceManagerFactory;
        this.logger = nodeEngine.getLogger(getClass());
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
                            logger.severe("Error in pending job schedule thread", e);
                            try {
                                Thread.sleep(3000L);
                            } catch (InterruptedException ex) {
                                logger.severe("Pending job schedule thread interrupted", ex);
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
            if (isWaitStrategy
                    && pendingJobInfo.getCheckTimes() > 0
                    && pendingJobQueue.size() > 1) {
                pendingJobInfo = selectRestoringOwner(pendingJobInfo);
            }
            schedulingPendingJobIds.add(pendingJobInfo.getJobId());
            return pendingJobInfo;
        } finally {
            pendingJobScheduleLock.unlock();
        }
    }

    /**
     * Parallel restore can enqueue a waiter before the job holding the last process or slot. After
     * a failed WAIT check, give a live owner a turn without moving the queue head. Only owners with
     * fewer failed attempts can bypass it, so a partial restore cannot monopolize retries. The
     * normal pre-allocation still validates each slot's identity and sequence.
     */
    private PendingJobInfo selectRestoringOwner(PendingJobInfo head) {
        ResourceManager manager = getInitializedResourceManager();
        if (manager == null) {
            return head;
        }
        PendingJobInfo selected = head;
        for (SlotProfile slot : manager.getAssignedSlots(Collections.emptyMap())) {
            PendingJobInfo owner = pendingJobQueue.getById(slot.getOwnerJobID());
            if (owner != null
                    && owner.getPendingSourceState() == PendingSourceState.RESTORE
                    && !schedulingPendingJobIds.contains(owner.getJobId())
                    && owner.getCheckTimes() < selected.getCheckTimes()) {
                selected = owner;
                if (owner.getCheckTimes() == 0) {
                    break;
                }
            }
        }
        return selected;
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
     * runningJobInfoIMap} instead of re-running the poisoned instance.
     *
     * @throws InterruptedException if queue waiting or retry sleep is interrupted
     * @throws Throwable any unchecked failure from {@code preApplyResources}; the reservation is
     *     released before propagation so a future scheduler iteration can retry.
     */
    private void pendingJobSchedule(long scheduleEpoch) throws Throwable {
        PendingJobInfo pendingJobInfo = reservePendingJobInfo();
        if (Objects.isNull(pendingJobInfo)) {
            // This situation almost never happens because pendingJobSchedule is single-threaded
            logger.warning("The peek job info is null");
            Thread.sleep(3000);
            return;
        }
        Long jobId = pendingJobInfo.getJobId();
        final JobMaster jobMaster = pendingJobInfo.getJobMaster();
        logger.fine(
                String.format(
                        "Start pending job schedule, pendingJob Size : %s",
                        pendingJobQueue.size()));
        logger.fine(
                String.format(
                        "Start calculating whether pending task resources are enough: %s", jobId));

        try {
            boolean preApplyResources;
            schedulingJobMasters.add(jobMaster);
            try {
                preApplyResources = jobMaster.preApplyResources();
            } catch (JobFailedException failure) {
                // A restore may still own running tasks. Leave it to the scheduler's recovery
                // path instead of completing it as a never-started submission.
                if (pendingJobInfo.getPendingSourceState() == PendingSourceState.RESTORE
                        || !isPendingJobSchedulerCurrent(scheduleEpoch)) {
                    throw failure;
                }
                completeFailJob(jobMaster, failure);
                pendingJobQueue.remove(pendingJobInfo);
                return;
            } finally {
                schedulingJobMasters.remove(jobMaster);
            }
            if (!isPendingJobSchedulerCurrent(scheduleEpoch)) {
                jobMaster.interrupt();
                // Drop the poisoned PendingJobInfo from the queue: its JobMaster has been
                // interrupted (which permanently completes jobMasterCompleteFuture exceptionally),
                // so the next-epoch scheduler must not re-dispatch it. Restore on the next
                // activation will rebuild a fresh PendingJobInfo from runningJobInfoIMap.
                pendingJobQueue.remove(pendingJobInfo);
                return;
            }
            if (!preApplyResources) {
                pendingJobInfo.recordFailedCheck();
                try {
                    PendingJobDiagnostic diagnostic =
                            PendingDiagnosticsCollector.collectJobDiagnostic(
                                    pendingJobInfo, Collections.emptyMap(), getResourceManager());
                    pendingJobInfo.recordSnapshot(diagnostic);
                } catch (Exception e) {
                    logger.warning(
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
                        logger.severe(ExceptionUtils.getMessage(e));
                    }
                    return;
                } else {
                    completeFailJob(jobMaster, new NoEnoughResourceException());
                    pendingJobQueue.remove(pendingJobInfo);
                    return;
                }
            }
            logger.info(String.format("Resources enough, start running: %s", jobId));
            // When deleting jobmaster from pendingJobQueue, make sure that there is a corresponding
            // jobMaster in the runningJobMasterMap
            runningJobMasterMap.put(jobId, jobMaster);
            pendingJobQueue.remove(pendingJobInfo);
            submitJobMaster(jobId, jobMaster, pendingJobInfo.getPendingSourceState());
        } finally {
            releasePendingJobInfo(pendingJobInfo);
        }
    }

    private void submitJobMaster(
            long jobId, JobMaster jobMaster, PendingSourceState pendingSourceState) {
        MDCExecutorService mdcExecutorService = MDCTracer.tracing(jobId, executorService);
        mdcExecutorService.submit(
                () -> {
                    try {
                        String jobFullName = jobMaster.getPhysicalPlan().getJobFullName();
                        JobStatus jobStatus = (JobStatus) runningJobStateIMap.get(jobId);
                        if (pendingSourceState == PendingSourceState.RESTORE
                                && jobStatus != JobStatus.CANCELING
                                && !jobMaster.isSavepointInProgress()
                                && !jobStatus.isEndState()) {
                            jobMaster.getPhysicalPlan().getPipelineList().stream()
                                    // A never-started pipeline must consume its first grant in
                                    // startJob, not cancel and request a second set of slots.
                                    .filter(
                                            pipeline ->
                                                    pipeline.getPipelineState()
                                                            != PipelineStatus.CREATED)
                                    .forEach(SubPlan::restorePipelineState);
                        }
                        logger.info(
                                String.format(
                                        "The %s %s is in %s state, restore pipeline and take over this job running",
                                        pendingSourceState, jobFullName, jobStatus));
                        jobMaster.run();
                    } finally {
                        if (jobMasterCompletedSuccessfully(jobMaster, pendingSourceState)) {
                            runningJobMasterMap.remove(jobId, jobMaster);
                        }
                    }
                });
    }

    /** Complete a pending job with the original scheduling failure before deployment. */
    private void completeFailJob(JobMaster jobMaster, Throwable failure) {
        JobResult jobResult = new JobResult(JobStatus.FAILED, ExceptionUtils.getMessage(failure));
        jobMaster.getPhysicalPlan().updateJobState(JobStatus.FAILED);
        jobMaster.getPhysicalPlan().completeJobEndFuture(jobResult);
        jobMaster.getJobMasterCompleteFuture().join();
        logger.warning("Failed to schedule job " + jobMaster.getJobId(), failure);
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
            NodeEngineImpl nodeEngine) {
        List<EventHandler> handlers =
                EventProcessor.loadEventHandlers(Thread.currentThread().getContextClassLoader());

        if (reportHttpEndpoint != null) {
            String ringBufferName = "zeta-job-event";
            int maxBufferCapacity = 2000;
            nodeEngine
                    .getHazelcastInstance()
                    .getConfig()
                    .addRingBufferConfig(
                            new Config()
                                    .getRingbufferConfig(ringBufferName)
                                    .setCapacity(maxBufferCapacity)
                                    .setBackupCount(0)
                                    .setAsyncBackupCount(1)
                                    .setTimeToLiveSeconds(0));
            Ringbuffer ringbuffer = nodeEngine.getHazelcastInstance().getRingbuffer(ringBufferName);
            JobEventHttpReportHandler httpReportHandler =
                    new JobEventHttpReportHandler(
                            reportHttpEndpoint, reportHttpHeaders, ringbuffer);
            handlers.add(httpReportHandler);
        }

        if (stainTraceFileBasePath != null && !stainTraceFileBasePath.isEmpty()) {
            String ringBufferName = "zeta-stain-trace-file-event";
            int maxBufferCapacity = 2000;
            nodeEngine
                    .getHazelcastInstance()
                    .getConfig()
                    .addRingBufferConfig(
                            new Config()
                                    .getRingbufferConfig(ringBufferName)
                                    .setCapacity(maxBufferCapacity)
                                    .setBackupCount(0)
                                    .setAsyncBackupCount(1)
                                    .setTimeToLiveSeconds(0));
            Ringbuffer ringbuffer = nodeEngine.getHazelcastInstance().getRingbuffer(ringBufferName);
            handlers.add(
                    new JobEventLocalFileHandler(
                            stainTraceFileBasePath,
                            java.time.Duration.ofSeconds(stainTraceFileFlushIntervalSeconds),
                            ringbuffer,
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

    /**
     * Check a worker's assignments across jobs against the current scheduling and recovery state.
     *
     * @param worker local member or remote invocation caller
     * @param member UUID from Hazelcast, independent of the worker-supplied payload
     * @param claims task groups and their original allocation sequences
     * @return one ownership status per claim in request order
     */
    public byte[] checkTaskGroupOwnership(
            Address worker, UUID member, List<OwnershipClaim> claims) {
        long epoch = pendingJobScheduleEpoch.get();
        byte[] result;
        if (canConfirmAssignments(epoch)) {
            Member live = nodeEngine.getClusterService().getMember(worker);
            result =
                    live != null && live.getUuid().equals(member)
                            ? TaskGroupOwnershipChecker.check(
                                    worker,
                                    member,
                                    claims,
                                    this::getJobMaster,
                                    this::isJobRestoreInProgress)
                            : new byte[claims.size()];
            if (canConfirmAssignments(epoch)) {
                return result;
            }
        } else {
            result = new byte[claims.size()];
        }
        // Neither a grant nor a revocation is authoritative across coordinator activations.
        Arrays.fill(result, OwnershipStatus.RETRYABLE);
        return result;
    }

    private boolean canConfirmAssignments(long epoch) {
        return isPendingJobSchedulerCurrent(epoch)
                && nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress());
    }

    /** A missing owner during coordinator recovery cannot definitively revoke a worker lease. */
    public boolean isJobRestoreInProgress() {
        PassiveCompletableFuture future = restoreAllJobFromMasterNodeSwitchFuture;
        return !isActive || (future != null && !future.isDone());
    }

    private void initCoordinatorService() {
        coordinatorServiceCleared.set(false);
        runningJobInfoIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
        runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_STATE_TIMESTAMPS);
        ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        pendingPipelineCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_PIPELINE_CLEANUP);
        pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
        // Never reuse the previous history view: teardown removes its listener registrations,
        // while requests already holding that view may still finish their reads.
        jobHistoryService =
                new JobHistoryService(
                        nodeEngine,
                        runningJobStateIMap,
                        logger,
                        pendingJobQueue.getJobIdMap(),
                        runningJobMasterMap,
                        nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_FINISHED_JOB_STATE),
                        nodeEngine
                                .getHazelcastInstance()
                                .getMap(Constant.IMAP_FINISHED_JOB_METRICS),
                        nodeEngine
                                .getHazelcastInstance()
                                .getMap(Constant.IMAP_FINISHED_JOB_VERTEX_INFO),
                        engineConfig.getHistoryJobExpireMinutes());
        eventProcessor =
                createJobEventProcessor(
                        engineConfig.getEventReportHttpApi(),
                        engineConfig.getEventReportHttpHeaders(),
                        engineConfig.getStainTraceFileBasePath(),
                        engineConfig.getStainTraceFileMaxEventsPerFile(),
                        engineConfig.getStainTraceFileMaxSizeMb(),
                        engineConfig.getStainTraceFileFlushIntervalSeconds(),
                        nodeEngine);

        // If the user has configured the connector package service, create it  on the master node.
        ConnectorJarStorageConfig connectorJarStorageConfig =
                engineConfig.getConnectorJarStorageConfig();
        if (connectorJarStorageConfig.getEnable()) {
            connectorPackageService = new ConnectorPackageService(seaTunnelServer);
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
        IMap<PipelineLocation, PipelineCleanupRecord> pendingCleanupIMap =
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
            logger.warning(
                    String.format(
                            "Skip pending pipeline cleanup: hazelcast not active: %s",
                            ExceptionUtils.getMessage(e)));
        } catch (Throwable t) {
            logger.warning(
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
        IMap<PipelineLocation, PipelineCleanupRecord> pendingCleanupIMap =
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
                    if (workerAddress == null
                            || nodeEngine.getClusterService().getMember(workerAddress) == null) {
                        continue;
                    }
                    try {
                        NodeEngineUtil.sendOperationToMemberNode(
                                        nodeEngine,
                                        new CleanTaskGroupContextOperation(taskGroupLocation),
                                        workerAddress)
                                .get();
                        updated.getCleanedTaskGroups().add(taskGroupLocation);
                    } catch (HazelcastInstanceNotActiveException e) {
                        logger.warning(
                                String.format(
                                        "%s clean TaskGroupContext failed: %s",
                                        taskGroupLocation, ExceptionUtils.getMessage(e)));
                    } catch (Exception e) {
                        logger.warning(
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
            logger.warning(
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
                runningJobStateIMap != null ? runningJobStateIMap.get(pipelineLocation) : null;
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
                        logger.warning(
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

        // A put for a resubmission waits until the previous owner's last state key is gone.
        runningJobInfoIMap.lock(jobId);
        try {
            JobInfo current = runningJobInfoIMap.get(jobId);
            if (current == null || isCleanupOwnedByCurrentJob(current, jobId, record)) {
                cleanupPendingJobStateMaps(record);
                if (current != null) {
                    runningJobInfoIMap.remove(jobId, current);
                }
            }
            removePendingJobCleanupRecord(jobId, record);
        } finally {
            runningJobInfoIMap.unlock(jobId);
        }
    }

    private void removePendingJobCleanupRecord(long jobId, JobCleanupRecord record) {
        try {
            pendingJobCleanupIMap.remove(jobId, record);
        } catch (Exception e) {
            logger.warning(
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
        return isCleanupOwnedByCurrentJob(runningJobInfoIMap.get(jobId), jobId, record);
    }

    private boolean isCleanupOwnedByCurrentJob(
            JobInfo currentJobInfo, long jobId, JobCleanupRecord record) {
        if (currentJobInfo == null || record == null) {
            return false;
        }
        if (currentJobInfo.getRegistrationId() != record.getRegistrationId()) {
            return false;
        }
        Object jobState = runningJobStateIMap.get(jobId);
        return jobState instanceof JobStatus && ((JobStatus) jobState).isEndState();
    }

    private void cleanupPendingJobStateMaps(JobCleanupRecord record) {
        // Clear handover state before discarding the pipeline keys needed by a retried cleanup.
        engineContext
                .getStateStores()
                .authoritative()
                .finalCheckpointStore()
                .ifPresent(
                        store ->
                                record.getStateKeys().stream()
                                        .filter(PipelineLocation.class::isInstance)
                                        .map(PipelineLocation.class::cast)
                                        .forEach(
                                                pipeline ->
                                                        store.removeIfOwned(
                                                                pipeline,
                                                                record.getRegistrationId())));
        removeKeys(runningJobStateIMap, record.getStateKeys());
        removeKeys(runningJobStateTimestampsIMap, record.getTimestampKeys());
    }

    private void removeKeys(IMap<Object, ?> map, Set<Object> keys) {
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
            logger.warning(
                    String.format(
                            "Failed to remove metrics context for pipeline %s: %s",
                            pipelineLocation, ExceptionUtils.getMessage(e)),
                    e);
            return false;
        }
    }

    /**
     * Keeps the same restore pending while the resource manager is unavailable. A timed-out release
     * may already have succeeded, so retry initialization from a fresh worker snapshot instead of
     * replaying the previous releases.
     */
    private boolean awaitWorkersForRestore() {
        while (!Thread.currentThread().isInterrupted() && seaTunnelServer.isMasterNode()) {
            try {
                if (getResourceManager().workerCount(Collections.emptyMap()) > 0) {
                    return seaTunnelServer.isMasterNode();
                }
                logger.info("Waiting for workers to register");
            } catch (RuntimeException failure) {
                Throwable cause = ExceptionUtils.getRootException(failure);
                if (cause instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    return false;
                }
                if (!(cause instanceof TimeoutException)
                        && !ExceptionUtil.isOperationNeedRetryException(cause)) {
                    throw failure;
                }
                logger.warning(
                        "Resource manager unavailable during master switch, retrying", failure);
            }
            try {
                Thread.sleep(1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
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
                                    runningJobInfoIMap.entrySet().stream()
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
                                () -> runningJobStateIMap.get(entry.getKey()),
                                new RetryUtils.RetryMaterial(
                                        Constant.OPERATION_RETRY_TIME,
                                        true,
                                        ExceptionUtil::isOperationNeedRetryException,
                                        Constant.OPERATION_RETRY_SLEEP));
            } catch (Exception e) {
                logger.warning(
                        String.format(
                                "Failed to read job state for job %s during zombie pre-filter,"
                                        + " skipping: %s",
                                entry.getKey(), e.getMessage()));
                continue;
            }
            if (jobState instanceof JobStatus && ((JobStatus) jobState).isEndState()) {
                restoreScannedJob(entry.getKey(), entry.getValue());
                zombieIterator.remove();
            }
        }
        if (needRestoreFromMasterNodeSwitchJobs.isEmpty()) {
            return;
        }
        if (!awaitWorkersForRestore()) {
            return;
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
                                                        restoreScannedJob(
                                                                entry.getKey(), entry.getValue());
                                                    } catch (Exception e) {
                                                        logger.severe(e);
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
            logger.severe(ExceptionUtils.getMessage(e));
            throw new SeaTunnelEngineException(e);
        }
    }

    /** Waiting for workers may span a cleanup and a new submission of the same job ID. */
    void restoreScannedJob(long jobId, JobInfo scanned) {
        Long initializing = initializingRegistrations.get(jobId);
        if ((initializing != null && initializing == scanned.getRegistrationId())
                || getJobMaster(jobId) != null) {
            return;
        }
        JobInfo current = runningJobInfoIMap.get(jobId);
        if (current != null && current.getRegistrationId() == scanned.getRegistrationId()) {
            restoreJobFromMasterActiveSwitch(jobId, scanned);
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
                            () -> runningJobStateIMap.get(jobId),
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
            runningJobInfoIMap.remove(jobId, jobInfo);
            return;
        }
        if (jobState instanceof JobStatus && ((JobStatus) jobState).isEndState()) {
            JobCleanupRecord cleanupRecord =
                    pendingJobCleanupIMap != null ? pendingJobCleanupIMap.get(jobId) : null;
            if (cleanupRecord != null
                    && cleanupRecord.getRegistrationId() == jobInfo.getRegistrationId()) {
                schedulePendingJobCleanup(jobId, cleanupRecord);
            } else {
                cleanupTerminalZombieJob(jobId, jobInfo, (JobStatus) jobState);
            }
            return;
        }

        JobMaster jobMaster =
                new JobMaster(
                        jobId,
                        jobInfo.getJobImmutableInformation(),
                        nodeEngine,
                        MDCTracer.tracing(jobId, executorService),
                        getResourceManager(),
                        getJobHistoryService(),
                        runningJobStateIMap,
                        runningJobStateTimestampsIMap,
                        ownedSlotProfilesIMap,
                        runningJobInfoIMap,
                        engineConfig,
                        seaTunnelServer);

        try {
            jobMaster.init(jobInfo, true);
        } catch (Exception e) {
            throw new SeaTunnelEngineException(String.format("Job id %s init failed", jobId), e);
        }

        // Resolve process savepoints before the queue can overwrite a durable decision.
        if ((jobState == JobStatus.DOING_SAVEPOINT || jobState == JobStatus.FAILING)
                && jobMaster.getCheckpointManager().hasProcessPipeline()) {
            jobMaster.getPhysicalPlan().recoverSavepoint();
            jobState = jobMaster.getJobStatus();
        }
        // A stopping job already owns any slots it needs to release. Queuing it behind
        // resource requests can deadlock a full cluster and PENDING would erase user intent.
        if (jobState == JobStatus.CANCELING || jobMaster.isSavepointInProgress()) {
            if (!isActive || !nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())) {
                jobMaster.interrupt();
                return;
            }
            jobMaster.neverNeedRestore();
            runningJobMasterMap.put(jobId, jobMaster);
            submitJobMaster(jobId, jobMaster, PendingSourceState.RESTORE);
            return;
        }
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
        if (!jobInfo.equals(runningJobInfoIMap.get(jobId))) {
            return;
        }
        JobImmutableInformation jobImmutableInformation = restoreJobImmutableInformation(jobInfo);
        cleanupTerminalZombieCheckpointIfNecessary(jobId, jobImmutableInformation, finalStatus);
        persistTerminalZombieHistoryIfNecessary(jobId, jobImmutableInformation, finalStatus);
        // Scanning by job ID can also find keys of a replacement submitted during history I/O.
        runningJobInfoIMap.lock(jobId);
        try {
            if (jobInfo.equals(runningJobInfoIMap.get(jobId))
                    && finalStatus == runningJobStateIMap.get(jobId)) {
                cleanupPendingJobStateMaps(
                        createTerminalZombieCleanupRecord(jobId, jobInfo, finalStatus));
                runningJobInfoIMap.remove(jobId, jobInfo);
            }
        } finally {
            runningJobInfoIMap.unlock(jobId);
        }
    }

    private void cleanupPendingJobStateForRestore(long jobId, JobCleanupRecord record) {
        runningJobInfoIMap.lock(jobId);
        try {
            JobInfo current = runningJobInfoIMap.get(jobId);
            if (current != null && isCleanupOwnedByCurrentJob(current, jobId, record)) {
                cleanupPendingJobStateMaps(record);
                runningJobInfoIMap.remove(jobId, current);
                removePendingJobCleanupRecord(jobId, record);
            }
        } finally {
            runningJobInfoIMap.unlock(jobId);
        }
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
        IMap<PipelineLocation, PipelineCleanupRecord> pendingCleanupIMap =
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
            logger.severe("check new active master error, will retry later.", e);
            seaTunnelServer.stopRealtimeMetricsService();
            try {
                clearCoordinatorService();
            } catch (Exception ex) {
                logger.warning("clear coordinator service failed.", ex);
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
        // pendingJobQueue corresponds to a JobInfo already persisted in runningJobInfoIMap, so
        // clearCoordinatorService can safely drop the local queue copy. Restore on the next
        // activation will rebuild PendingJobInfo entries from runningJobInfoIMap via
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
                logger.warning(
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
            logger.warning("close resource manager error: " + e);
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

    /** Publishes the manager to scheduling and heartbeat callers only after takeover completes. */
    public ResourceManager getResourceManager() {
        if (resourceManager == null) {
            synchronized (this) {
                if (resourceManager == null) {
                    resourceManager = initializeResourceManager();
                }
            }
        }
        return resourceManager;
    }

    private ResourceManager initializeResourceManager() {
        ResourceManager manager =
                resourceManagerFactory.createResourceManager(nodeEngine, engineConfig);
        // Each manager handles its own init failure. We own cleanup once init succeeds.
        manager.init();
        try {
            reconcileProcessSlots(manager);
            return manager;
        } catch (RuntimeException failure) {
            try {
                manager.close();
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    /**
     * Releases reservations left by a master that failed between a worker grant and publication of
     * the pipeline assignments. No child exists yet to expire such a reservation.
     *
     * <p>Only the initial worker snapshot is safe to reconcile. During normal scheduling an
     * unpublished slot may belong to an in-flight request from this master.
     */
    private void reconcileProcessSlots(ResourceManager manager) {
        Map<Long, Set<SlotProfile>> unclaimed = new HashMap<>();
        for (WorkerProfile worker : manager.getRegisterWorker().values()) {
            if (!worker.isProcessWorker()) {
                continue;
            }
            for (SlotProfile slot : worker.getAssignedSlots()) {
                unclaimed
                        .computeIfAbsent(slot.getOwnerJobID(), ignored -> new HashSet<>())
                        .add(slot);
            }
        }
        if (unclaimed.isEmpty()) {
            return;
        }

        for (Map<TaskGroupLocation, SlotProfile> pipeline : ownedSlotProfilesIMap.values()) {
            pipeline.forEach(
                    (group, slot) -> {
                        Set<SlotProfile> grants = unclaimed.get(group.getJobId());
                        if (grants != null) {
                            // SlotProfile equality includes the worker, slot ID and grant sequence.
                            grants.remove(slot);
                        }
                    });
        }
        if (!nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())) {
            return;
        }
        List<CompletableFuture<Void>> releases = new ArrayList<>();
        unclaimed.forEach(
                (jobId, slots) -> {
                    if (!slots.isEmpty()) {
                        logger.info(
                                String.format(
                                        "Releasing %d unpublished slot grants for job %s",
                                        slots.size(), jobId));
                        releases.add(manager.releaseResources(jobId, new ArrayList<>(slots)));
                    }
                });
        CompletableFuture.allOf(releases.toArray(new CompletableFuture[0])).join();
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

    /** A restore reads the original registration. Only a fresh submission allocates a new ID. */
    JobInfo newRegistration(long timestamp, Data job) {
        long id =
                nodeEngine
                        .getHazelcastInstance()
                        .getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME)
                        .newId();
        return new JobInfo(timestamp, job, id);
    }

    /** call by client to submit job */
    public PassiveCompletableFuture<Void> submitJob(
            long jobId, Data jobImmutableInformation, boolean isStartWithSavePoint) {
        CompletableFuture<Void> jobSubmitFuture = new CompletableFuture<>();

        // Check if the current jobID is already running. If so, complete the submission
        // successfully.
        // This avoids potential issues like redundant job restores or other anomalies.
        if (getJobMaster(jobId) != null) {
            logger.warning(
                    String.format(
                            "The job %s is currently running; no need to submit again.", jobId));
            jobSubmitFuture.complete(null);
            return new PassiveCompletableFuture<>(jobSubmitFuture);
        }

        MDCExecutorService mdcExecutorService = MDCTracer.tracing(jobId, executorService);
        mdcExecutorService.submit(
                () -> {
                    JobMaster jobMaster;
                    JobInfo submittedJobInfo = null;
                    boolean publicationAttempted = false;
                    try {
                        submittedJobInfo =
                                newRegistration(
                                        System.currentTimeMillis(), jobImmutableInformation);
                        if (initializingRegistrations.putIfAbsent(
                                        jobId, submittedJobInfo.getRegistrationId())
                                != null) {
                            throw new JobException("Job " + jobId + " is being initialized");
                        }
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
                                        this.nodeEngine,
                                        mdcExecutorService,
                                        getResourceManager(),
                                        getJobHistoryService(),
                                        runningJobStateIMap,
                                        runningJobStateTimestampsIMap,
                                        ownedSlotProfilesIMap,
                                        runningJobInfoIMap,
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
                        // A failed distributed write may still have reached the owner.
                        publicationAttempted = true;
                        if (runningJobInfoIMap.putIfAbsent(jobId, submittedJobInfo) != null) {
                            throw new JobException("Job " + jobId + " is already registered");
                        }
                        jobMaster.init(submittedJobInfo, false);
                        pendingJobQueue.put(
                                new PendingJobInfo(PendingSourceState.SUBMIT, jobMaster));
                    } catch (Throwable e) {
                        // Only the failed registration can be withdrawn. Another submission may
                        // already own the pending queue entry or the running master.
                        if (publicationAttempted) {
                            try {
                                runningJobInfoIMap.remove(jobId, submittedJobInfo);
                            } catch (Exception cleanupFailure) {
                                e.addSuppressed(cleanupFailure);
                            }
                        }
                        String errorMsg = ExceptionUtils.getMessage(e);
                        logger.severe(String.format("submit job %s error %s ", jobId, errorMsg));
                        jobSubmitFuture.completeExceptionally(new JobException(errorMsg));
                        return;
                    } finally {
                        if (submittedJobInfo != null) {
                            initializingRegistrations.remove(
                                    jobId, submittedJobInfo.getRegistrationId());
                        }
                    }
                    // A caller observing success must already be able to resolve the master.
                    jobSubmitFuture.complete(null);
                    jobMaster.getPhysicalPlan().updateJobState(JobStatus.PENDING);
                    logger.info(
                            String.format(
                                    "The submit job enter the pending queue , jobId: %s , jobName: %s",
                                    jobId, jobMaster.getJobImmutableInformation().getJobName()));
                });
        return new PassiveCompletableFuture<>(jobSubmitFuture);
    }

    private void validateCheckpointRestoreSourceJobIsTerminal(
            JobImmutableInformation jobImmutableInformation, long destinationJobId) {
        CheckpointRestoreValidator.validate(
                jobImmutableInformation, destinationJobId, this::resolveSourceJobStatusForRestore);
    }

    private JobImmutableInformation deserializeJobImmutableInformation(
            Data jobImmutableInformation) {
        return nodeEngine.getSerializationService().toObject(jobImmutableInformation);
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
        Object state = runningJobStateIMap.get(sourceJobId);
        return state instanceof JobStatus ? (JobStatus) state : null;
    }

    public PassiveCompletableFuture<Void> savePoint(long jobId) {
        CompletableFuture<Void> voidCompletableFuture = new CompletableFuture<>();
        if (!runningJobMasterMap.containsKey(jobId)) {
            SavePointFailedException exception =
                    new SavePointFailedException(
                            "The job with id '" + jobId + "' not running, save point failed");
            logger.warning(exception);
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
                                            logger.warning(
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
                logger.fine(String.format("Cancel pending tasks : %s", jobId));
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
                logger.fine(String.format("Stop pending tasks : %s", jobId));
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
            return resolveHistoryStatus(jobHistoryService.getFinishedJobStateImap().get(jobId));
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
                collectRunningWorkerAddresses(ownedSlotProfilesIMap, runningJobIds);

        List<RawJobMetrics> metrics = new ArrayList<>();

        addresses.forEach(
                address -> {
                    try {
                        if (nodeEngine.getClusterService().getMember(address) != null) {
                            RawJobMetrics rawJobMetrics =
                                    (RawJobMetrics)
                                            NodeEngineUtil.sendOperationToMemberNode(
                                                            nodeEngine,
                                                            new GetMetricsOperation(runningJobIds),
                                                            address)
                                                    .get();
                            metrics.add(rawJobMetrics);
                        }
                    }
                    // HazelcastInstanceNotActiveException. It means that the node is
                    // offline, so waiting for the taskGroup to restore can be successful
                    catch (HazelcastInstanceNotActiveException e) {
                        logger.warning(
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
                collectRunningWorkerAddresses(ownedSlotProfilesIMap, runningJobIds);

        List<RawJobMetrics> metrics = new ArrayList<>();
        for (Address address : addresses) {
            try {
                if (nodeEngine.getClusterService().getMember(address) != null) {
                    RawJobMetrics rawJobMetrics =
                            (RawJobMetrics)
                                    NodeEngineUtil.sendOperationToMemberNode(
                                                    nodeEngine,
                                                    new GetMetricsOperation(
                                                            runningJobIds, metricNamePrefixes),
                                                    address)
                                            .get(timeoutMs, TimeUnit.MILLISECONDS);
                    metrics.add(rawJobMetrics);
                }
            } catch (TimeoutException e) {
                logger.warning(String.format("get metrics timeout from worker %s", address));
            } catch (HazelcastInstanceNotActiveException e) {
                logger.warning(
                        String.format(
                                "get metrics with exception: %s.", ExceptionUtils.getMessage(e)));
            } catch (Exception e) {
                logger.warning(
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
                collectRunningWorkerAddresses(ownedSlotProfilesIMap, runningJobIds);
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
        if (ownedSlotProfiles == null || runningJobIds == null || runningJobIds.isEmpty()) {
            return Collections.emptySet();
        }

        Set<Address> addresses = new HashSet<>();
        // Realtime metrics polling can start before coordinator state is fully initialized.
        ownedSlotProfiles.forEach(
                (pipelineLocation, pipelineOwnedSlotProfiles) -> {
                    if (pipelineLocation == null
                            || pipelineOwnedSlotProfiles == null
                            || !runningJobIds.contains(pipelineLocation.getJobId())) {
                        return;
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
                });
        return addresses;
    }

    private RawJobMetrics fetchRawMetricsFromWorker(
            Address address, Set<Long> runningJobIds, String[] metricNamePrefixes, long timeoutMs) {
        try {
            if (address == null) {
                return null;
            }
            if (nodeEngine.getClusterService().getMember(address) == null) {
                return null;
            }
            return (RawJobMetrics)
                    NodeEngineUtil.sendOperationToMemberNode(
                                    nodeEngine,
                                    new GetMetricsOperation(runningJobIds, metricNamePrefixes),
                                    address)
                            .get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            logger.warning(String.format("get metrics timeout from worker %s", address));
            return null;
        } catch (HazelcastInstanceNotActiveException e) {
            logger.warning(
                    String.format("get metrics with exception: %s.", ExceptionUtils.getMessage(e)));
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (Exception e) {
            logger.warning(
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

        JobInfo runningJobInfo = runningJobInfoIMap.get(jobId);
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
                        nodeEngine.getSerializationService(),
                        classLoaderService);
        return DAGUtils.getJobDAGInfo(
                logicalDag,
                jobImmutableInformation,
                engineConfig,
                true,
                new ExecutionAddress(
                        nodeEngine.getMasterAddress().getHost(),
                        nodeEngine.getMasterAddress().getPort()),
                new HashSet<>());
    }

    private JobImmutableInformation restoreJobImmutableInformation(JobInfo jobInfo) {
        return nodeEngine.getSerializationService().toObject(jobInfo.getJobImmutableInformation());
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
        if (historyService.getFinishedJobStateImap().containsKey(jobId)) {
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
                jobInfo.getRegistrationId(),
                finalStatus,
                collectTerminalZombieKeys(runningJobStateIMap, jobId),
                collectTerminalZombieKeys(runningJobStateTimestampsIMap, jobId),
                System.currentTimeMillis());
    }

    private Set<Object> collectTerminalZombieKeys(IMap<Object, ?> sourceMap, long jobId) {
        if (sourceMap == null) {
            return Collections.emptySet();
        }
        return sourceMap.keySet().stream()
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
            return ((String) key).startsWith("checkpoint_state_" + jobId + "_")
                    || ((String) key).startsWith(PhysicalVertex.executionIdPrefix(jobId));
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

        if (runningJobMaster == null) {
            // Recovery publishes the pending entry before the scan completes. Scheduling
            // publishes the running entry before removing the pending one.
            boolean restoring = isJobRestoreInProgress();
            PendingJobInfo pending = pendingJobQueue.getById(taskGroupLocation.getJobId());
            runningJobMaster = runningJobMasterMap.get(taskGroupLocation.getJobId());
            if (runningJobMaster == null
                    && (restoring
                            || (pending != null
                                    && pending.getPendingSourceState()
                                            == PendingSourceState.RESTORE))) {
                logger.info(
                        String.format(
                                "Job %s not found and restore still in progress, worker will retry",
                                taskGroupLocation.getJobId()));
                throw new JobRestoreInProgressException(
                        String.format(
                                "Job %s not running (restore in progress)",
                                taskGroupLocation.getJobId()));
            }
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
        Member lost = event.getMember();
        runningJobMasterMap
                .values()
                .forEach(
                        master -> {
                            for (SubPlan pipeline : master.getPhysicalPlan().getPipelineList()) {
                                makeTasksFailed(master, pipeline.getCoordinatorVertexList(), lost);
                                makeTasksFailed(master, pipeline.getPhysicalVertexList(), lost);
                            }
                        });
    }

    private void makeTasksFailed(JobMaster master, List<PhysicalVertex> vertices, Member lost) {
        for (PhysicalVertex vertex : vertices) {
            ExecutionState state = vertex.getExecutionState();
            if (state != ExecutionState.DEPLOYING
                    && state != ExecutionState.RUNNING
                    && state != ExecutionState.CANCELING) {
                continue;
            }
            // A delayed departure can race a replacement at the same address or a new deployment.
            Long execution = vertex.currentDeploymentId();
            TaskGroupLocation group = vertex.getTaskGroupLocation();
            SlotProfile slot = master.getOwnedSlotProfiles(group);
            if (slot == null
                    || !lost.getAddress().equals(slot.getWorker())
                    || !slot.matchesMember(lost.getUuid())) {
                continue;
            }
            TaskExecutionState failure =
                    new TaskExecutionState(
                            group,
                            ExecutionState.FAILED,
                            new JobException(
                                    String.format(
                                            "The taskGroup(%s) deployed node(%s, member %s) offline",
                                            group, lost.getAddress(), lost.getUuid())));
            vertex.updateStateByExecutionService(
                    execution == null ? failure : failure.withExecutionId(execution));
        }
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
                logger.warning(
                        String.format(
                                "%s did not terminate within 20 seconds, forcing shutdown.",
                                schedulerName));
                scheduler.shutdownNow();
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    logger.warning(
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
