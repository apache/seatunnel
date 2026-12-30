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
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord.Target;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.JobCounter;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ThreadPoolStatus;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;

import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.core.EntryView;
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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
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
import java.util.concurrent.RejectedExecutionException;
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

    /**
     * IMap key is jobId and value is {@link JobInfo}. Tuple2 key is JobMaster init timestamp and
     * value is the jobImmutableInformation which is sent by client when submit job
     *
     * <p>This IMap is used to recovery runningJobInfoIMap in JobMaster when a new master node
     * active
     */
    private IMap<Long, JobInfo> runningJobInfoIMap;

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

    // Duplicate local requests must observe the first initialization's result, even before
    // getJobMaster can find the job. The distributed registration remains authoritative.
    private final Map<Long, CompletableFuture<Void>> submissions = new ConcurrentHashMap<>();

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
    private volatile UUID activation;
    // Exhausted recovery reads must not turn a missing local JobMaster into proof of revocation.
    private final Map<Long, UUID> unresolvedRecoveries = new ConcurrentHashMap<>();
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

    private volatile PassiveCompletableFuture<Void> restoreAllJobFromMasterNodeSwitchFuture;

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
                            jobInfo ->
                                    jobInfo.isPublished()
                                            && !schedulingPendingJobIds.contains(
                                                    jobInfo.getJobId()));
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
                    && owner.isPublished()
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

        boolean preApplyResources;
        schedulingJobMasters.add(jobMaster);
        try {
            if (!isPendingJobSchedulerCurrent(scheduleEpoch)
                    || resumePendingTermination(pendingJobInfo)) {
                releasePendingJobInfo(pendingJobInfo);
                return;
            }
            preApplyResources = jobMaster.preApplyResources();
        } catch (Throwable e) {
            releasePendingJobInfo(pendingJobInfo);
            throw e;
        } finally {
            schedulingJobMasters.remove(jobMaster);
        }
        boolean handedOff = false;
        try {
            if (!isPendingJobSchedulerCurrent(scheduleEpoch)) {
                jobMaster.interrupt();
                // Drop the poisoned PendingJobInfo from the queue: its JobMaster has been
                // interrupted (which permanently completes jobMasterCompleteFuture exceptionally),
                // so the next-epoch scheduler must not re-dispatch it. Restore on the next
                // activation will rebuild a fresh PendingJobInfo from runningJobInfoIMap.
                pendingJobQueue.remove(pendingJobInfo);
                return;
            }
            if (pendingJobQueue.getById(jobId) != pendingJobInfo) {
                return; // Cancellation took ownership while resources were being checked.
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
                    rejectPending(pendingJobInfo);
                    return;
                }
            }
            logger.info(String.format("Resources enough, start running: %s", jobId));
            // When deleting jobmaster from pendingJobQueue, make sure that there is a corresponding
            // jobMaster in the runningJobMasterMap
            synchronized (jobMaster.getPhysicalPlan()) {
                if (pendingJobQueue.getById(jobId) != pendingJobInfo
                        || !pendingJobInfo.isPublished()) {
                    return;
                }
                runningJobMasterMap.put(jobId, jobMaster);
                // Publish before checking the epoch. Either step-down sees and interrupts
                // this owner, or we retain responsibility for returning the grants below.
                if (!isPendingJobSchedulerCurrent(scheduleEpoch)) {
                    runningJobMasterMap.remove(jobId, jobMaster);
                    return;
                }
                try {
                    submitJobMaster(jobId, jobMaster);
                    handedOff = true;
                    pendingJobQueue.remove(pendingJobInfo);
                } catch (RejectedExecutionException busy) {
                    runningJobMasterMap.remove(jobId, jobMaster);
                    throw busy;
                }
            }
        } finally {
            if (preApplyResources && !handedOff) {
                jobMaster.releaseInitialGrants();
            }
            releasePendingJobInfo(pendingJobInfo);
        }
    }

    private void submitJobMaster(long jobId, JobMaster jobMaster) {
        MDCExecutorService mdcExecutorService = MDCTracer.tracing(jobId, executorService);
        mdcExecutorService.submit(
                () -> {
                    try {
                        if (runningJobMasterMap.get(jobId) != jobMaster) {
                            jobMaster.interrupt();
                            return;
                        }
                        jobMaster.run();
                    } finally {
                        runningJobMasterMap.remove(jobId, jobMaster);
                    }
                });
    }

    /**
     * A cancellation or rejection can reach the state map even if all replies were lost. Resume
     * that decision before a WAIT job can request more resources or a REJECT can overwrite it.
     */
    private boolean resumePendingTermination(PendingJobInfo entry) {
        JobMaster master = entry.getJobMaster();
        JobStatus status;
        synchronized (master.getPhysicalPlan()) {
            if (pendingJobQueue.getById(entry.getJobId()) != entry || !entry.isPublished()) {
                return true;
            }
            status = readJobState(entry.getJobId(), master::getJobStatus);
            if (status == JobStatus.CANCELING || status == JobStatus.FAILING) {
                entry.beginCompletion();
                dispatchTermination(activation, entry);
                return true;
            }
            if (status == null || !status.isEndState()) {
                return false;
            }
            entry.beginCompletion();
        }
        completeFreshSubmission(
                entry,
                new JobResult(
                        status,
                        status == JobStatus.FAILED
                                        && entry.getPendingSourceState()
                                                != PendingSourceState.RESTORE
                                ? ExceptionUtils.getMessage(new NoEnoughResourceException())
                                : master.getErrorMessage()));
        return true;
    }

    /** A restored job may own live pipelines even when it could not obtain every missing slot. */
    @VisibleForTesting
    void rejectPending(PendingJobInfo entry) {
        if (resumePendingTermination(entry)) {
            return;
        }
        JobMaster master = entry.getJobMaster();
        synchronized (master.getPhysicalPlan()) {
            if (pendingJobQueue.getById(entry.getJobId()) != entry || !entry.isPublished()) {
                return;
            }
            if (entry.getPendingSourceState() == PendingSourceState.RESTORE) {
                UUID owner = activation;
                requireActiveMaster(owner, entry.getJobId());
                master.getPhysicalPlan().rejectBeforeStart(new NoEnoughResourceException());
                entry.beginCompletion();
                dispatchTermination(owner, entry);
                return;
            }
            decideFreshSubmission(entry, JobStatus.FAILED);
        }
        completeFreshSubmission(
                entry,
                new JobResult(
                        JobStatus.FAILED,
                        ExceptionUtils.getMessage(new NoEnoughResourceException())));
    }

    /**
     * Publish the decision before withdrawing the entry from scheduling. Caller holds plan lock.
     */
    private void decideFreshSubmission(PendingJobInfo entry, JobStatus target) {
        JobMaster master = entry.getJobMaster();
        JobStatus current = readJobState(entry.getJobId(), master::getJobStatus);
        if (current != target) {
            master.getPhysicalPlan().transitionBeforeStart(current, target);
        }
        entry.beginCompletion();
    }

    /** Keep a completing entry visible to waiters while archiving off the scheduling thread. */
    private void completeFreshSubmission(PendingJobInfo entry, JobResult result) {
        completeFreshSubmission(entry, result, false);
    }

    private void completeFreshSubmission(PendingJobInfo entry, JobResult result, boolean inline) {
        JobMaster master = entry.getJobMaster();
        UUID owner = activation;
        if (owner == null) {
            master.interrupt();
            return;
        }
        master.getJobMasterCompleteFuture()
                .whenComplete((ignored, error) -> pendingJobQueue.remove(entry));
        Runnable finish =
                () -> {
                    if (owner != null
                            && owner.equals(activation)
                            && pendingJobQueue.getById(entry.getJobId()) == entry) {
                        master.getPhysicalPlan().completeJobEndFuture(result);
                    }
                };
        if (inline) {
            finish.run();
            return;
        }
        try {
            executorService.execute(finish);
        } catch (RejectedExecutionException busy) {
            retryLater(owner, finish);
        }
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
     * Returns true while this coordinator is not yet active or has not finished restoring jobs
     * after a master switch. Workers treat missing jobs as retryable (never owned) during this
     * window so valid child leases are not revoked before recovery populates the job maps.
     */
    public boolean isJobRestoreInProgress() {
        if (!isActive) {
            return true;
        }
        PassiveCompletableFuture<Void> recovery = restoreAllJobFromMasterNodeSwitchFuture;
        return recovery == null || !recovery.isDone();
    }

    /**
     * Missing slot ownership is meaningful only after a successful restoration scan. A failed scan
     * also completes its future, but cannot authorize reclaiming any previous grant.
     */
    public boolean hasRestoredJobs() {
        PassiveCompletableFuture<Void> recovery = restoreAllJobFromMasterNodeSwitchFuture;
        return isActive
                && recovery != null
                && recovery.isDone()
                && !recovery.isCompletedExceptionally();
    }

    /** A lease lookup is authoritative only within one uninterrupted master activation. */
    public UUID currentMasterActivation() {
        UUID owner = activation;
        return isActive && nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())
                ? owner
                : null;
    }

    public boolean isRecoveryUnresolved(long jobId) {
        UUID current = activation;
        return current != null && current.equals(unresolvedRecoveries.get(jobId));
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
        // Freeze the takeover set before activation admits fresh submissions. Worker
        // discovery and job initialization can still proceed asynchronously.
        UUID owner = activation;
        List<Map.Entry<Long, JobInfo>> registrations = snapshotRegistrations();
        restoreAllJobFromMasterNodeSwitchFuture =
                new PassiveCompletableFuture<>(
                        CompletableFuture.runAsync(
                                () ->
                                        restoreAllRunningJobFromMasterNodeSwitch(
                                                owner, registrations),
                                executorService));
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

        // A new attempt may already be running. Its metrics are protected below, but its
        // presence must not prevent us from retrying an older execution's cleanup.
        if (!record.getPendingExecutions().isEmpty()) {
            if (!record.equals(pendingCleanupIMap.get(pipelineLocation))) {
                return;
            }
            Set<Target> acknowledged = new LinkedHashSet<>();
            for (Target target : record.getPendingExecutions()) {
                if (record.getAwaitingArchive().contains(target)) {
                    continue;
                }
                try {
                    if (CleanTaskGroupContextOperation.send(nodeEngine, target)) {
                        acknowledged.add(target);
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    logger.warning("Retrying cleanup for " + target, e);
                }
            }
            record = acknowledgeCleanup(pipelineLocation, acknowledged);
            if (record == null || !record.getPendingExecutions().isEmpty()) {
                return;
            }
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

            // Only pre-upgrade code populated the address-only map. The previous cluster was
            // fully stopped, so its in-memory contexts are gone. Address reuse is irrelevant.
            // Preserve malformed entries for diagnosis instead of sending an unscoped RPC.
            if (updated.getTaskGroups() != null) {
                updated.getTaskGroups()
                        .forEach(
                                (location, address) -> {
                                    if (address != null
                                            && location != null
                                            && pipelineLocation.equals(
                                                    location.getPipelineLocation())) {
                                        updated.getCleanedTaskGroups().add(location);
                                    }
                                });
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

    /** Subtract only acknowledgements for the immutable targets sent outside the map lock. */
    private PipelineCleanupRecord acknowledgeCleanup(
            PipelineLocation pipeline, Set<Target> acknowledged) {
        while (true) {
            PipelineCleanupRecord current = pendingPipelineCleanupIMap.get(pipeline);
            if (current == null || current.getPendingExecutions().isEmpty()) {
                return null;
            }
            Set<Target> pending = new LinkedHashSet<>(current.getPendingExecutions());
            if (!pending.removeAll(acknowledged)) {
                return null;
            }
            PipelineCleanupRecord updated = current.withPendingExecutions(pending);
            if (updated.isCleaned()) {
                if (pendingPipelineCleanupIMap.remove(pipeline, current)) {
                    return null;
                }
            } else if (pendingPipelineCleanupIMap.replace(pipeline, current, updated)) {
                return updated;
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
                        : new LinkedHashMap<>(record.getTaskGroups());
        Set<TaskGroupLocation> cleanedTaskGroups =
                record.getCleanedTaskGroups() == null
                        ? new LinkedHashSet<>()
                        : new LinkedHashSet<>(record.getCleanedTaskGroups());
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

        retireJobRegistration(jobId, record);
    }

    /**
     * Keep the registration until the last unversioned key has been removed. Serialize local
     * cleanup and savepoint-start cleanup against putIfAbsent on this single job ID.
     */
    private void retireJobRegistration(long jobId, JobCleanupRecord record) {
        runningJobInfoIMap.lock(jobId);
        try {
            JobInfo current = runningJobInfoIMap.get(jobId);
            if (current == null) {
                // Legacy cleanup removed the registration first. Only those records can have
                // orphaned state. A delayed cleanup for an identified run has no such authority.
                if (record.getOwner().getRunId() == null) {
                    cleanupPendingJobStateMaps(jobId, record);
                }
            } else if (current.identity().equals(record.getOwner())) {
                Object status = runningJobStateIMap.get(jobId);
                if (status == null) {
                    // Resume only the persisted obligation for this run. An absent status by
                    // itself does not authorize cleanup.
                    if (pendingJobCleanupIMap == null
                            || !record.equals(pendingJobCleanupIMap.get(jobId))) {
                        return;
                    }
                } else if (!(status instanceof JobStatus) || !((JobStatus) status).isEndState()) {
                    return;
                }
                cleanupPendingJobStateMaps(jobId, record);
                if (!runningJobInfoIMap.remove(jobId, current)) {
                    return;
                }
            }
            if (pendingJobCleanupIMap != null) {
                removePendingJobCleanupRecord(jobId, record);
            }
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
        if (!currentJobInfo.identity().equals(record.getOwner())) {
            return false;
        }
        Object jobState = runningJobStateIMap.get(jobId);
        return jobState instanceof JobStatus && ((JobStatus) jobState).isEndState();
    }

    /** The terminal status remains visible to a successor until every dependent key is gone. */
    private void cleanupPendingJobStateMaps(long jobId, JobCleanupRecord record) {
        removeKeys(runningJobStateTimestampsIMap, record.getTimestampKeys());
        Set<Object> keys = record.getStateKeys();
        if (keys != null) {
            for (Object key : keys) {
                if (!Long.valueOf(jobId).equals(key)) {
                    runningJobStateIMap.remove(key);
                }
            }
            if (keys.contains(jobId)) {
                runningJobStateIMap.remove(jobId);
            }
        }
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

    private List<Map.Entry<Long, JobInfo>> snapshotRegistrations() {
        try {
            return RetryUtils.retryWithException(
                    () -> new ArrayList<>(runningJobInfoIMap.entrySet()),
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            throw new SeaTunnelEngineException(
                    "Failed to fetch running jobs from IMap during master switch restore", e);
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
    @VisibleForTesting
    void restoreAllRunningJobFromMasterNodeSwitch(
            UUID owner, List<Map.Entry<Long, JobInfo>> needRestoreFromMasterNodeSwitchJobs) {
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
            if (jobState == null
                    || (jobState instanceof JobStatus && ((JobStatus) jobState).isEndState())) {
                restoreRegistration(owner, entry);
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
                logger.severe(ExceptionUtils.getMessage(e));
                throw new SeaTunnelEngineException("wait worker register error", e);
            }
        }
        List<CompletableFuture<Void>> collect = new ArrayList<>();
        for (Map.Entry<Long, JobInfo> entry : needRestoreFromMasterNodeSwitchJobs) {
            try {
                collect.add(
                        CompletableFuture.runAsync(
                                () -> restoreRegistration(owner, entry),
                                MDCTracer.tracing(entry.getKey(), executorService)));
            } catch (RejectedExecutionException busy) {
                deferRecovery(owner, entry.getKey(), busy, () -> restoreRegistration(owner, entry));
            }
        }

        try {
            CompletableFuture<Void> voidCompletableFuture =
                    CompletableFuture.allOf(collect.toArray(new CompletableFuture[0]));
            voidCompletableFuture.get();
        } catch (Exception e) {
            logger.severe(ExceptionUtils.getMessage(e));
            throw new SeaTunnelEngineException(e);
        }
    }

    /** One unreadable job must not prevent unrelated jobs from being taken over. */
    private void restoreRegistration(UUID owner, Map.Entry<Long, JobInfo> entry) {
        try {
            restoreJobFromMasterActiveSwitch(entry.getKey(), entry.getValue(), owner);
            unresolvedRecoveries.remove(entry.getKey(), owner);
        } catch (Exception error) {
            deferRecovery(owner, entry.getKey(), error, () -> restoreRegistration(owner, entry));
            logger.severe(
                    "Failed to restore job "
                            + entry.getKey()
                            + " run "
                            + entry.getValue().identity(),
                    error);
        }
    }

    /** Retry transient failures only. Invalid metadata must remain visible for diagnosis. */
    private void deferRecovery(UUID owner, long id, Exception cause, Runnable retry) {
        if (!owner.equals(activation)) {
            return;
        }
        unresolvedRecoveries.put(id, owner);
        if (isTransientRecoveryFailure(cause)) {
            retryLater(
                    owner,
                    () -> {
                        if (isRecoveryUnresolved(id)) {
                            retry.run();
                        }
                    });
        }
    }

    private static boolean isTransientRecoveryFailure(Exception failure) {
        return failure instanceof RecoveryReadFailure
                || failure instanceof RejectedExecutionException
                || ExceptionUtil.isOperationNeedRetryException(failure);
    }

    /** Timer callbacks only dispatch. A saturated coordinator must not lose the next attempt. */
    private void retryLater(UUID owner, Runnable retry) {
        masterActiveListener.schedule(
                () -> {
                    if (!owner.equals(activation)) {
                        return;
                    }
                    try {
                        executorService.execute(retry);
                    } catch (RejectedExecutionException busy) {
                        if (owner.equals(activation) && !executorService.isShutdown()) {
                            retryLater(owner, retry);
                        }
                    }
                },
                Constant.OPERATION_RETRY_SLEEP,
                TimeUnit.MILLISECONDS);
    }

    /** A cleanup marker survives removal of the status. Resume that exact run before diagnosing. */
    private void recoverMissingStatus(long jobId, JobInfo jobInfo) {
        JobCleanupRecord cleanup =
                pendingJobCleanupIMap == null ? null : pendingJobCleanupIMap.get(jobId);
        if (cleanup != null && jobInfo.identity().equals(cleanup.getOwner())) {
            if (shouldCleanup(cleanup)) {
                retireJobRegistration(jobId, cleanup);
            } else {
                schedulePendingJobCleanup(jobId, cleanup);
            }
        } else if (jobInfo.getRunId() == null) {
            runningJobInfoIMap.remove(jobId, jobInfo);
        } else {
            reportIncompleteInitialization(jobId, jobInfo);
        }
    }

    /** SaveMode may already have taken effect. Do not replay initialization on takeover. */
    private void reportIncompleteInitialization(long jobId, JobInfo registration) {
        runningJobInfoIMap.lock(jobId);
        try {
            if (!registration.equals(runningJobInfoIMap.get(jobId))
                    || runningJobStateIMap.containsKey(jobId)
                    || !nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())) {
                return;
            }
            JobImmutableInformation job =
                    deserializeJobImmutableInformation(registration.getJobImmutableInformation());
            String error =
                    "Missing job state for registered run "
                            + registration.getRunId()
                            + " of job "
                            + jobId
                            + ". Check initialization side effects before restarting.";
            logger.severe(error);
            JobHistoryService.JobState failure =
                    new JobHistoryService.JobState(
                            jobId,
                            job.getJobName(),
                            JobStatus.FAILED,
                            job.getCreateTime(),
                            null,
                            System.currentTimeMillis(),
                            Collections.emptyMap(),
                            error);
            RetryUtils.retryWithException(
                    () -> {
                        jobHistoryService.storeFinishedJobState(failure);
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception failure) {
            throw new SeaTunnelEngineException(
                    "Cannot record incomplete initialization of job " + jobId, failure);
        } finally {
            runningJobInfoIMap.unlock(jobId);
        }
    }

    @VisibleForTesting
    void restoreJobFromMasterActiveSwitch(@NonNull Long jobId, @NonNull JobInfo jobInfo) {
        restoreJobFromMasterActiveSwitch(jobId, jobInfo, activation);
    }

    /** A scan is discovery only. Publication and retirement can race the wait for workers. */
    private boolean ownsRecovery(UUID owner, long jobId, JobInfo expected) {
        if (owner == null
                || !owner.equals(activation)
                || !nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())) {
            return false;
        }
        EntryView<Long, JobInfo> actual =
                readJobState(jobId, () -> runningJobInfoIMap.getEntryView(jobId));
        return actual != null
                && expected.equals(actual.getValue())
                && owner.equals(activation)
                && nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress());
    }

    private static <T> T readJobState(long id, RetryUtils.Execution<T, Exception> read) {
        try {
            return RetryUtils.retryWithException(
                    read,
                    new RetryUtils.RetryMaterial(
                            // One immediate retry for a lost reply. Persistent read failures
                            // yield this worker and continue on the recovery scheduler.
                            2, true, ExceptionUtil::isOperationNeedRetryException, 0));
        } catch (Exception failure) {
            if (ExceptionUtil.isOperationNeedRetryException(failure)) {
                throw new RecoveryReadFailure(id, failure);
            }
            throw new SeaTunnelEngineException("Cannot read job " + id, failure);
        }
    }

    private static final class RecoveryReadFailure extends SeaTunnelEngineException {
        private RecoveryReadFailure(long id, Exception failure) {
            super("Cannot verify job " + id + " after retries", failure);
        }
    }

    private void restoreJobFromMasterActiveSwitch(long jobId, JobInfo jobInfo, UUID owner) {
        if (owner == null || !owner.equals(activation)) {
            return;
        }
        if (jobInfo.getReservingMaster() != null) {
            if (jobInfo.getReservingMaster().equals(owner)
                    || runningJobInfoIMap.remove(jobId, jobInfo)) {
                return;
            }
            // Only publication of the exact scanned reservation can transfer responsibility.
            JobInfo published = runningJobInfoIMap.get(jobId);
            if (published == null
                    || published.getReservingMaster() != null
                    || !jobInfo.identity().equals(published.identity())) {
                return;
            }
            jobInfo = published;
        }
        if (getJobMaster(jobId) != null || !ownsRecovery(owner, jobId, jobInfo)) {
            return;
        }
        Object jobState = readJobState(jobId, () -> runningJobStateIMap.get(jobId));
        if (!ownsRecovery(owner, jobId, jobInfo)) {
            return;
        }
        if (jobState == null) {
            recoverMissingStatus(jobId, jobInfo);
            return;
        }
        if (jobState instanceof JobStatus && ((JobStatus) jobState).isEndState()) {
            cleanupTerminalZombieJob(owner, jobId, jobInfo, (JobStatus) jobState);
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
            jobMaster.init(jobInfo.identity(), true);
        } catch (Exception e) {
            throw new SeaTunnelEngineException(String.format("Job id %s init failed", jobId), e);
        }

        if (!ownsRecovery(owner, jobId, jobInfo) || getJobMaster(jobId) != null) {
            jobMaster.interrupt();
            return;
        }

        if (jobState == JobStatus.DOING_SAVEPOINT) {
            try {
                JobInfo registration = jobInfo;
                jobState =
                        jobMaster
                                .getPhysicalPlan()
                                .recoverSavepoint(() -> ownsRecovery(owner, jobId, registration));
                if (!ownsRecovery(owner, jobId, jobInfo) || getJobMaster(jobId) != null) {
                    jobMaster.interrupt();
                    return;
                }
            } catch (RuntimeException unavailable) {
                jobMaster.interrupt();
                throw unavailable;
            }
        }
        // A cancellation already owns any slots it needs to release. Queuing it behind
        // resource requests can deadlock a full cluster and PENDING would erase user intent.
        if (jobState == JobStatus.CANCELING
                || jobState == JobStatus.FAILING
                || jobState == JobStatus.DOING_SAVEPOINT) {
            resumeTermination(owner, jobMaster);
            return;
        }
        try {
            enqueue(owner, jobMaster, PendingSourceState.RESTORE);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SeaTunnelEngineException(
                    String.format(
                            "Job id %s restore interrupted while entering pending queue", jobId),
                    e);
        }
        logger.info(String.format("Restored job %s entered the pending queue", jobId));
    }

    /** Hold the original registration through every destructive operation keyed only by job ID. */
    @VisibleForTesting
    void cleanupTerminalZombieJob(UUID owner, long jobId, JobInfo jobInfo, JobStatus finalStatus) {
        runningJobInfoIMap.lock(jobId);
        try {
            if (!ownsRecovery(owner, jobId, jobInfo)
                    || runningJobStateIMap.get(jobId) != finalStatus) {
                return;
            }
            JobCleanupRecord existing = pendingJobCleanupIMap.get(jobId);
            if (existing != null && existing.getOwner().equals(jobInfo.identity())) {
                schedulePendingJobCleanup(jobId, existing);
                return;
            }
            JobImmutableInformation job = restoreJobImmutableInformation(jobInfo);
            cleanupTerminalZombieCheckpointIfNecessary(jobId, job, finalStatus);
            persistTerminalZombieHistoryIfNecessary(jobId, job, finalStatus);
            JobCleanupRecord record =
                    createTerminalZombieCleanupRecord(jobId, jobInfo, finalStatus);
            // Persist the obligation before removing the status. A successor can resume it.
            boolean installed =
                    existing == null
                            ? pendingJobCleanupIMap.putIfAbsent(jobId, record) == null
                            : pendingJobCleanupIMap.replace(jobId, existing, record);
            if (installed) {
                retireJobRegistration(jobId, record);
            } else {
                throw new IllegalStateException("Cleanup changed for terminal job " + jobId);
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
                if (sameJob && currentRecord != null) {
                    if (currentRecord.getPendingExecutions().isEmpty()) {
                        pendingCleanupIMap.remove(pipelineLocation, currentRecord);
                    } else {
                        // Invalidate the old metrics wipe, not the obligation to retire its tasks.
                        PipelineCleanupRecord outstanding =
                                currentRecord.withPendingExecutions(
                                        currentRecord.getPendingExecutions());
                        outstanding.setMetricsImapCleaned(true);
                        pendingCleanupIMap.replace(pipelineLocation, currentRecord, outstanding);
                    }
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
                activation = UUID.randomUUID();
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
        activation = null;
        unresolvedRecoveries.clear();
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
        // A submitter can be blocked in put while holding the queue monitor. Interrupt
        // the old generation before waiting for it to leave the publication section.
        executorService.shutdownNow();
        synchronized (pendingJobQueue) {
            pendingJobQueue.clear();
        }
        // shutdownNow also discards submissions that have never started.
        submissions.forEach(
                (id, future) ->
                        future.completeExceptionally(
                                new JobRestoreInProgressException(
                                        "Master changed, submission outcome unknown for job "
                                                + id)));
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

    /** Lazy load for resource manager */
    public ResourceManager getResourceManager() {
        if (resourceManager == null) {
            synchronized (this) {
                if (resourceManager == null) {
                    ResourceManager manager =
                            resourceManagerFactory.createResourceManager(nodeEngine, engineConfig);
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

    /** call by client to submit job */
    public PassiveCompletableFuture<Void> submitJob(
            long jobId, Data jobImmutableInformation, boolean isStartWithSavePoint) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> existing = submissions.putIfAbsent(jobId, result);
        if (existing != null) {
            return new PassiveCompletableFuture<>(existing);
        }
        result.whenComplete((ignored, failure) -> submissions.remove(jobId, result));
        long epoch = pendingJobScheduleEpoch.get();
        try {
            requireSubmissionOwner(jobId, epoch);
            if (getJobMaster(jobId) != null) {
                result.complete(null);
            } else {
                MDCExecutorService executor = MDCTracer.tracing(jobId, executorService);
                executor.submit(
                        () -> {
                            try {
                                initializeSubmission(
                                        jobId,
                                        jobImmutableInformation,
                                        isStartWithSavePoint,
                                        executor,
                                        epoch,
                                        result);
                            } catch (Throwable error) {
                                logger.severe("Failed to submit job " + jobId, error);
                                result.completeExceptionally(
                                        new JobException(ExceptionUtils.getMessage(error)));
                            }
                        });
            }
        } catch (RuntimeException rejected) {
            result.completeExceptionally(rejected);
        }
        return new PassiveCompletableFuture<>(result);
    }

    /** A failed request may roll back only the registration it installed, never a queue by ID. */
    private void initializeSubmission(
            long jobId,
            Data data,
            boolean startWithSavepoint,
            MDCExecutorService executor,
            long epoch,
            CompletableFuture<Void> submission)
            throws Exception {
        validateCheckpointRestoreSourceJobIsTerminal(
                deserializeJobImmutableInformation(data), jobId);
        requireSubmissionOwner(jobId, epoch);
        JobCleanupRecord pending =
                pendingJobCleanupIMap == null ? null : pendingJobCleanupIMap.get(jobId);
        if (pending != null && isCleanupOwnedByCurrentJob(jobId, pending)) {
            if (!startWithSavepoint) {
                throw new JobException(
                        String.format(
                                "The job id %s is waiting for terminal state cleanup, please retry later.",
                                jobId));
            }
            retireJobRegistration(jobId, pending);
        }
        if (!startWithSavepoint
                && getJobHistoryService().getJobMetrics(jobId) != JobMetrics.empty()) {
            throw new JobException(
                    String.format(
                            "The job id %s has already been submitted and is not starting with a savepoint.",
                            jobId));
        }
        UUID owner = activation;
        JobInfo registration = JobInfo.newRun(System.currentTimeMillis(), data);
        publishRegistration(jobId, registration, epoch);
        Submission attempt = new Submission(owner, jobId, registration, submission);
        boolean initializationStarted = false;
        try {
            requireSubmissionOwner(jobId, epoch);
            if (startWithSavepoint) {
                cleanupPendingPipelineCleanupForRestore(jobId);
            }
            JobMaster master =
                    new JobMaster(
                            jobId,
                            data,
                            nodeEngine,
                            executor,
                            getResourceManager(),
                            getJobHistoryService(),
                            runningJobStateIMap,
                            runningJobStateTimestampsIMap,
                            ownedSlotProfilesIMap,
                            runningJobInfoIMap,
                            engineConfig,
                            seaTunnelServer);
            initializationStarted = true;
            master.init(registration.identity(), false);
            requireSubmissionOwner(jobId, epoch);
            enqueue(owner, master, PendingSourceState.SUBMIT, attempt);
        } catch (Throwable error) {
            // SaveMode can have effects before init returns. Never discard evidence of that run.
            if (!ownsSubmission(epoch)) {
                attempt.unknown(error);
                return;
            }
            if (initializationStarted) {
                attempt.fail(error);
                return;
            } else {
                try {
                    runningJobInfoIMap.remove(jobId, registration);
                } catch (RuntimeException rollbackFailure) {
                    error.addSuppressed(rollbackFailure);
                }
            }
            throw error;
        }
    }

    /**
     * Ties the client reply to the run that may already have applied SaveMode. Do not report a
     * definitive failure while a successor could still see a runnable registration.
     */
    private final class Submission {
        private final UUID owner;
        private final long id;
        private final JobInfo registration;
        private final CompletableFuture<Void> result;

        private Submission(
                UUID owner, long id, JobInfo registration, CompletableFuture<Void> result) {
            this.owner = owner;
            this.id = id;
            this.registration = registration;
            this.result = result;
        }

        private void unknown(Throwable error) {
            result.completeExceptionally(
                    new JobRestoreInProgressException(
                            "Cannot confirm submission outcome for job " + id, error));
        }

        private void fail(Throwable original) {
            try {
                boolean failed = recordFailure();
                unresolvedRecoveries.remove(id, owner);
                if (failed) {
                    result.completeExceptionally(
                            new JobException(ExceptionUtils.getMessage(original)));
                } else {
                    unknown(original);
                }
            } catch (RuntimeException failure) {
                logger.severe(
                        "Cannot finalize failed submission " + registration.identity(), failure);
                if (owner.equals(activation) && isTransientRecoveryFailure(failure)) {
                    deferRecovery(owner, id, failure, () -> fail(original));
                } else {
                    unknown(failure);
                }
            }
        }

        private boolean recordFailure() {
            runningJobInfoIMap.lock(id);
            try {
                if (!ownsRecovery(owner, id, registration) || getJobMaster(id) != null) {
                    return false;
                }
                Object status = runningJobStateIMap.get(id);
                if (status == null) {
                    recoverMissingStatus(id, registration);
                    retireFailedRestore();
                    return true;
                }
                if (status == JobStatus.CREATED
                        || status == JobStatus.INITIALIZING
                        || status == JobStatus.PENDING) {
                    runningJobStateIMap.replace(id, status, JobStatus.FAILED);
                }
                if (runningJobStateIMap.get(id) != JobStatus.FAILED) {
                    return false;
                }
                cleanupTerminalZombieJob(owner, id, registration, JobStatus.FAILED);
                return true;
            } finally {
                runningJobInfoIMap.unlock(id);
            }
        }

        /**
         * Only the submitting master knows that init returned with an error. A restore DAG skips
         * cluster SaveMode, so its partial plan can be removed after recording the failure. Keep
         * the registration on takeover or when SaveMode may have run.
         */
        private void retireFailedRestore() {
            JobImmutableInformation job =
                    deserializeJobImmutableInformation(registration.getJobImmutableInformation());
            if (!job.isRestoreJob()) {
                return;
            }
            LogicalDag dag = nodeEngine.getSerializationService().toObject(job.getLogicalDag());
            if (!dag.isStartWithSavePoint() || !ownsRecovery(owner, id, registration)) {
                return;
            }
            JobCleanupRecord cleanup =
                    createTerminalZombieCleanupRecord(id, registration, JobStatus.FAILED);
            if (!runningJobStateIMap.containsKey(id)
                    && pendingJobCleanupIMap.putIfAbsent(id, cleanup) == null) {
                retireJobRegistration(id, cleanup);
            }
        }
    }

    /**
     * A put from the former master may arrive after the new master's recovery scan. Keep it inert
     * until a second ownership check and a conditional publish. A retry can replace an abandoned
     * reservation, but never a published run. A lost reply is resolved by reading back the exact
     * value rather than assuming the operation failed.
     */
    private void publishRegistration(long jobId, JobInfo registration, long epoch) {
        UUID owner = activation;
        requireSubmissionOwner(jobId, epoch);
        JobInfo candidate = registration.reserveFor(owner);
        JobInfo previous;
        try {
            previous = runningJobInfoIMap.putIfAbsent(jobId, candidate);
        } catch (RuntimeException uncertain) {
            confirmRegistration(jobId, candidate, uncertain);
            previous = null;
        }
        if (previous != null) {
            requireSubmissionOwner(jobId, epoch);
            if (previous.getReservingMaster() == null) {
                throw new JobException(
                        "Job " + jobId + " already has a registered run, please retry later.");
            }
            replaceRegistration(jobId, previous, candidate);
        }
        if (!ownsSubmission(epoch)) {
            runningJobInfoIMap.remove(jobId, candidate);
            throw new JobException("Master changed while reserving job " + jobId);
        }
        replaceRegistration(jobId, candidate, registration);
    }

    private void replaceRegistration(long jobId, JobInfo previous, JobInfo next) {
        boolean replaced;
        try {
            replaced = runningJobInfoIMap.replace(jobId, previous, next);
        } catch (RuntimeException uncertain) {
            confirmRegistration(jobId, next, uncertain);
            return;
        }
        if (!replaced) {
            throw new JobException("Reservation for job " + jobId + " changed during submission");
        }
    }

    private void confirmRegistration(long jobId, JobInfo expected, RuntimeException failure) {
        JobInfo current;
        try {
            current = runningJobInfoIMap.get(jobId);
        } catch (RuntimeException readFailure) {
            failure.addSuppressed(readFailure);
            throw failure;
        }
        if (!expected.equals(current)) {
            throw failure;
        }
    }

    private boolean ownsSubmission(long epoch) {
        return isPendingJobSchedulerCurrent(epoch)
                && nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress());
    }

    private void requireSubmissionOwner(long jobId, long epoch) {
        if (!ownsSubmission(epoch)) {
            throw new JobException("Master changed while submitting job " + jobId);
        }
    }

    /** A stopping job must release restored slots without first requesting new ones. */
    private void resumeTermination(UUID owner, JobMaster master) {
        long id = master.getJobId();
        requireActiveMaster(owner, id);
        master.neverNeedRestore();
        if (runningJobMasterMap.putIfAbsent(id, master) == null) {
            try {
                submitJobMaster(id, master);
            } catch (RuntimeException rejected) {
                runningJobMasterMap.remove(id, master);
                throw rejected;
            }
        }
    }

    /** The scheduler may claim an entry only after both insertion and state publication succeed. */
    @VisibleForTesting
    void enqueue(UUID owner, JobMaster master, PendingSourceState source)
            throws InterruptedException {
        enqueue(owner, master, source, null);
    }

    private void enqueue(
            UUID owner, JobMaster master, PendingSourceState source, Submission submission)
            throws InterruptedException {
        PendingJobInfo pending = PendingJobInfo.staging(source, master);
        try {
            synchronized (pendingJobQueue) {
                requireActiveMaster(owner, master.getJobId());
                pendingJobQueue.put(pending);
            }
            publishPending(owner, pending, submission);
        } catch (InterruptedException | RuntimeException | Error failure) {
            pendingJobQueue.remove(pending);
            master.interrupt();
            throw failure;
        }
    }

    /**
     * Retain the initialized plan and original client future across an uncertain read. Repeating
     * initialization could run SaveMode twice.
     */
    private void publishPending(UUID owner, PendingJobInfo pending, Submission submission) {
        JobMaster master = pending.getJobMaster();
        long id = pending.getJobId();
        try {
            synchronized (master.getPhysicalPlan()) {
                requireActiveMaster(owner, id);
                if (pendingJobQueue.getById(id) == pending && !pending.isCompleting()) {
                    publishState(owner, pending);
                }
            }
        } catch (RuntimeException unavailable) {
            if (submission == null || !isTransientRecoveryFailure(unavailable)) {
                throw unavailable;
            }
            retryLater(
                    owner,
                    () -> {
                        try {
                            publishPending(owner, pending, submission);
                        } catch (RuntimeException failure) {
                            if (pendingJobQueue.remove(pending)) {
                                master.interrupt();
                                submission.fail(failure);
                            } else {
                                submission.unknown(failure);
                            }
                        }
                    });
            return;
        }
        pendingJobQueue.release();
        if (submission != null) {
            unresolvedRecoveries.remove(id, owner);
            submission.result.complete(null);
        }
    }

    private void publishState(UUID owner, PendingJobInfo pending) {
        JobMaster master = pending.getJobMaster();
        long id = pending.getJobId();
        JobStatus status = readJobState(id, master::getJobStatus);
        if (status == JobStatus.CANCELING || status == JobStatus.FAILING) {
            pending.beginCompletion();
            dispatchTermination(owner, pending);
            return;
        }
        if (status != null && status.isEndState()) {
            // Cancellation can win while the entry is still STAGING and lose its reply.
            // Existing waiters still belong to this master, including its history write.
            pending.beginCompletion();
            completeFreshSubmission(pending, new JobResult(status, master.getErrorMessage()));
            return;
        }
        // The scheduling queue is local. Never replace a live run's durable phase with a
        // queue position, especially while a savepoint is waiting for its last pipeline.
        if (status != JobStatus.PENDING
                && status != JobStatus.RUNNING
                && status != JobStatus.DOING_SAVEPOINT
                && status != JobStatus.SCHEDULED) {
            master.getPhysicalPlan().transitionBeforeStart(status, JobStatus.PENDING);
            if (readJobState(id, master::getJobStatus) != JobStatus.PENDING) {
                throw new JobException("Cannot publish pending job " + id);
            }
        }
        requireActiveMaster(owner, id);
        pending.publish();
    }

    private void requireActiveMaster(UUID owner, long jobId) {
        if (owner == null
                || !owner.equals(activation)
                || !nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())) {
            throw new JobException("Master changed before scheduling job " + jobId);
        }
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
        PassiveCompletableFuture<Void> recovery = restoreAllJobFromMasterNodeSwitchFuture;
        if (recovery == null) {
            throw new JobRestoreInProgressException("Coordinator is not ready for job " + jobId);
        }
        recovery.join();
        JobMaster runningJobMaster = findRegisteredMaster(jobId);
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

    /** Neither a terminal result nor a cancellation ACK can be inferred during takeover. */
    private JobMaster findRegisteredMaster(long id) {
        JobMaster master = getJobMaster(id);
        if (master != null) {
            return master;
        }
        if (isJobRestoreInProgress() || isRecoveryUnresolved(id) || submissions.containsKey(id)) {
            throw new JobRestoreInProgressException(
                    "Job " + id + " is being registered or restored");
        }
        return getJobMaster(id);
    }

    public PassiveCompletableFuture<Void> cancelJob(long jobId) {
        return requestCancellation(jobId, false);
    }

    public PassiveCompletableFuture<Void> stopJob(long jobId) {
        return requestCancellation(jobId, true);
    }

    private PassiveCompletableFuture<Void> requestCancellation(long id, boolean force) {
        UUID owner = activation;
        JobMaster master = findRegisteredMaster(id);
        if (master == null) {
            return new PassiveCompletableFuture<>(CompletableFuture.completedFuture(null));
        }
        return new PassiveCompletableFuture<>(
                CompletableFuture.runAsync(() -> cancelJob(owner, master, force), executorService));
    }

    private void cancelJob(UUID owner, JobMaster master, boolean force) {
        long id = master.getJobId();
        PendingJobInfo fresh = null;
        synchronized (master.getPhysicalPlan()) {
            requireActiveMaster(owner, id);
            PendingJobInfo entry = pendingJobQueue.getById(id);
            if (entry != null && entry.getJobMaster() == master) {
                if (entry.isCompleting()) {
                    if (force && entry.getPendingSourceState() == PendingSourceState.RESTORE) {
                        master.getPhysicalPlan().cancelBeforeStart(true);
                    }
                    return;
                }
                if (entry.getPendingSourceState() == PendingSourceState.RESTORE) {
                    master.getPhysicalPlan().cancelBeforeStart(force);
                    entry.beginCompletion();
                    dispatchTermination(owner, entry);
                    return;
                }
                decideFreshSubmission(entry, JobStatus.CANCELED);
                fresh = entry;
            } else {
                if (runningJobMasterMap.get(id) != master) {
                    throw new JobRestoreInProgressException(
                            "Cancellation target changed for job " + id);
                }
                if (master.getPhysicalPlan().cancelBeforeStart(force)) {
                    return;
                }
            }
        }
        if (fresh != null) {
            completeFreshSubmission(fresh, new JobResult(JobStatus.CANCELED), true);
        } else if (force) {
            master.stopJob();
        } else {
            master.cancelJob();
        }
    }

    /** Once termination is durable the scheduler must never claim this entry for deployment. */
    private void dispatchTermination(UUID owner, PendingJobInfo entry) {
        synchronized (entry.getJobMaster().getPhysicalPlan()) {
            if (pendingJobQueue.getById(entry.getJobId()) != entry) {
                return;
            }
            try {
                resumeTermination(owner, entry.getJobMaster());
                pendingJobQueue.remove(entry);
            } catch (RejectedExecutionException busy) {
                retryLater(owner, () -> dispatchTermination(owner, entry));
            }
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
                jobInfo.identity(),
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
            boolean restoring =
                    isJobRestoreInProgress() || isRecoveryUnresolved(taskGroupLocation.getJobId());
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
        Address address = event.getMember().getAddress();
        UUID member = event.getMember().getUuid();
        runningJobMasterMap
                .values()
                .forEach(
                        master -> {
                            for (var pipeline : master.getPhysicalPlan().getPipelineList()) {
                                makeTasksFailed(
                                        master,
                                        pipeline.getCoordinatorVertexList(),
                                        address,
                                        member);
                                makeTasksFailed(
                                        master, pipeline.getPhysicalVertexList(), address, member);
                            }
                        });
    }

    private void makeTasksFailed(
            JobMaster master, List<PhysicalVertex> vertices, Address address, UUID member) {
        for (PhysicalVertex vertex : vertices) {
            // Capture the attempt before the distributed assignment read. The vertex rechecks
            // this ID under its own monitor if a retry wins while the read is in flight.
            Long attempt = vertex.currentDeploymentId();
            if (attempt == null) {
                continue;
            }
            TaskGroupLocation group = vertex.getTaskGroupLocation();
            SlotProfile slot = master.getOwnedSlotProfiles(group);
            if (slot == null
                    || !address.equals(slot.getWorker())
                    || !SlotProfile.issuedBy(slot.getSequence(), member)) {
                continue;
            }
            ExecutionState state = vertex.getExecutionState();
            if (master.isActive()
                    && (state == ExecutionState.DEPLOYING
                            || state == ExecutionState.RUNNING
                            || state == ExecutionState.CANCELING)) {
                vertex.updateStateByExecutionService(
                        new TaskExecutionState(
                                group,
                                ExecutionState.FAILED,
                                new JobException(
                                        String.format(
                                                "The taskGroup(%s) deployed node(%s) offline (member %s)",
                                                group, address, member)),
                                attempt));
            }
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
