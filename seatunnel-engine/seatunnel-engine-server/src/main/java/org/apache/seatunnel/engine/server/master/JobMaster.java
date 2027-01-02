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

package org.apache.seatunnel.engine.server.master;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.api.common.multitable.MultiTableFailedTable;
import org.apache.seatunnel.api.common.multitable.MultiTableFailureHelper;
import org.apache.seatunnel.api.common.multitable.MultiTableFailurePhase;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.sink.SaveModeExecuteLocation;
import org.apache.seatunnel.api.sink.SaveModeExecuteWrapper;
import org.apache.seatunnel.api.sink.SaveModeHandler;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SupportSaveMode;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSink;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.ExceptionUtil;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCloseReason;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointException;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointPlan;
import org.apache.seatunnel.engine.server.dag.DAGUtils;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.PlanUtils;
import org.apache.seatunnel.engine.server.dag.physical.ResourceUtils;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupMetricsOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.lineage.LineageConfig;
import org.apache.seatunnel.lineage.LineageEventType;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.Getter;
import lombok.NonNull;

import java.net.URL;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static com.hazelcast.jet.impl.util.ExceptionUtil.withTryCatch;
import static org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode.HANDLE_SAVE_MODE_FAILED;
import static org.apache.seatunnel.common.constants.JobMode.BATCH;

public class JobMaster {
    private static final ILogger LOGGER = Logger.getLogger(JobMaster.class);

    private final Object metricsLock = new Object();

    private PhysicalPlan physicalPlan;

    private final Data jobImmutableInformationData;

    private final NodeEngine nodeEngine;

    private final ExecutorService executorService;

    /**
     * Isolated pool for OpenLineage HTTP emission; see {@link
     * org.apache.seatunnel.engine.server.CoordinatorService#getLineageEmissionExecutor()}. Must not
     * be the shared coordinator executor — a slow receiver must not starve PlanUtils or checkpoint
     * scheduling.
     */
    private final ExecutorService lineageEmissionExecutor;

    private final FlakeIdGenerator flakeIdGenerator;

    private final ResourceManager resourceManager;

    private final JobHistoryService jobHistoryService;

    private CheckpointManager checkpointManager;

    private CompletableFuture<JobResult> jobMasterCompleteFuture;

    private JobImmutableInformation jobImmutableInformation;

    private long initializationTimestamp;

    private boolean restart;

    private LogicalDag logicalDag;

    private volatile JobDAGInfo jobDAGInfo;

    private SeaTunnelServer seaTunnelServer;

    /**
     * we need store slot used by task in Hazelcast IMap and release or reuse it when a new master
     * node active.
     */
    private final IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap;

    private final IMap<Object, Object> runningJobStateIMap;

    private final IMap<Object, Object> runningJobStateTimestampsIMap;

    // TODO add config to change value
    private boolean isPhysicalDAGInfo = true;

    private final EngineConfig engineConfig;

    private boolean isRunning = true;

    private Map<Integer, CheckpointPlan> checkpointPlanMap;

    private final Map<Integer, List<SlotProfile>> releasedSlotWhenTaskGroupFinished;

    private final AtomicLong lineageHeartbeatTime = new AtomicLong();

    /** Resolved once on first use; see {@link #resolveLineageConfig()}. */
    private volatile LineageConfig lineageConfig;

    /** Lineage emissions waiting to be sent; see {@link #submitLineageEmission(Runnable)}. */
    private final Deque<LineageEmission> lineageEmissions = new ArrayDeque<>();

    private static final class LineageEmission {
        private final Runnable task;
        private final LineageEventType type;

        private LineageEmission(Runnable task, LineageEventType type) {
            this.task = task;
            this.type = type;
        }
    }

    private final Object lineageEmissionLock = new Object();

    /** Whether a drain task is already running. Guarded by {@code lineageEmissionLock}. */
    private boolean drainingLineageEmissions;

    private final IMap<Long, JobInfo> runningJobInfoIMap;

    /**
     * Workers this job has run task groups on, accumulated across restores.
     *
     * <p>Concurrent because the restore path is. Every restoring pipeline calls {@code add()} on
     * this from its own thread in {@link #preApplyResources(SubPlan)}, holding only its own {@code
     * SubPlan} monitor, and a restore that lands on a worker not seen before inserts a new element.
     * Unlike the pre-applied futures map, whose keys are all installed before the job runs, this
     * really does grow structurally under concurrent writers, which is the case an unsynchronized
     * hash collection cannot survive. It is also read while that happens, by {@code DAGUtils}
     * through the generated getter.
     */
    @Getter
    private final Set<ExecutionAddress> historyExecutionAddress = ConcurrentHashMap.newKeySet();

    /** If the job or pipeline cancel by user, needRestore will be false */
    @Getter private volatile boolean needRestore = true;

    /** Whether this JobMaster was recreated after an active-master switch. */
    private volatile boolean masterFailoverRestore;

    private CheckpointConfig jobCheckpointConfig;

    @Getter private Long jobId;

    public String getErrorMessage() {
        return errorMessage;
    }

    private String errorMessage;

    public JobMaster(
            @NonNull Long jobId,
            @NonNull Data jobImmutableInformationData,
            @NonNull NodeEngine nodeEngine,
            @NonNull ExecutorService executorService,
            @NonNull ExecutorService lineageEmissionExecutor,
            @NonNull ResourceManager resourceManager,
            @NonNull JobHistoryService jobHistoryService,
            @NonNull IMap runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsIMap,
            @NonNull IMap ownedSlotProfilesIMap,
            @NonNull IMap<Long, JobInfo> runningJobInfoIMap,
            EngineConfig engineConfig,
            SeaTunnelServer seaTunnelServer) {
        this.jobId = jobId;
        this.jobImmutableInformationData = jobImmutableInformationData;
        this.nodeEngine = nodeEngine;
        this.executorService = executorService;
        this.lineageEmissionExecutor = lineageEmissionExecutor;
        flakeIdGenerator =
                this.nodeEngine
                        .getHazelcastInstance()
                        .getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME);
        this.ownedSlotProfilesIMap = ownedSlotProfilesIMap;
        this.resourceManager = resourceManager;
        this.jobHistoryService = jobHistoryService;
        this.runningJobStateIMap = runningJobStateIMap;
        this.runningJobStateTimestampsIMap = runningJobStateTimestampsIMap;
        this.runningJobInfoIMap = runningJobInfoIMap;
        this.engineConfig = engineConfig;
        this.seaTunnelServer = seaTunnelServer;
        this.releasedSlotWhenTaskGroupFinished = new ConcurrentHashMap<>();
    }

    public synchronized void init(long initializationTimestamp, boolean restart) throws Exception {
        this.initializationTimestamp = initializationTimestamp;
        this.restart = restart;
        this.masterFailoverRestore = restart;
        jobImmutableInformation =
                nodeEngine.getSerializationService().toObject(jobImmutableInformationData);
        jobCheckpointConfig =
                createJobCheckpointConfig(
                        engineConfig.getCheckpointConfig(), jobImmutableInformation.getJobConfig());

        LOGGER.info(
                String.format(
                        "Init JobMaster for Job %s (%s) ",
                        jobImmutableInformation.getJobConfig().getName(),
                        jobImmutableInformation.getJobId()));
        LOGGER.info(
                String.format(
                        "Job %s (%s) needed jar urls %s",
                        jobImmutableInformation.getJobConfig().getName(),
                        jobImmutableInformation.getJobId(),
                        jobImmutableInformation.getPluginJarsUrls()));
        ClassLoader appClassLoader = Thread.currentThread().getContextClassLoader();

        List<Set<URL>> logicalVertexJarsList = jobImmutableInformation.getLogicalVertexJarsList();
        List<ClassLoader> logicalVertexClassLoaders = new ArrayList<>();
        for (Set<URL> urls : logicalVertexJarsList) {
            logicalVertexClassLoaders.add(
                    seaTunnelServer
                            .getClassLoaderService()
                            .getClassLoader(jobImmutableInformation.getJobId(), urls));
        }
        logicalDag =
                DAGUtils.restoreLogicalDag(
                        jobImmutableInformation,
                        nodeEngine.getSerializationService(),
                        logicalVertexClassLoaders);

        Map<Long, ClassLoader> logicalVertexIdClassLoaderMap = new HashMap<>();
        int i = 0;
        for (Long id : logicalDag.getLogicalVertexMap().keySet()) {
            logicalVertexIdClassLoaderMap.put(id, logicalVertexClassLoaders.get(i++));
        }
        try {
            if (!restart
                    && !logicalDag.isStartWithSavePoint()
                    && ReadonlyConfig.fromMap(logicalDag.getJobConfig().getEnvOptions())
                            .get(EnvCommonOptions.SAVEMODE_EXECUTE_LOCATION)
                            .equals(SaveModeExecuteLocation.CLUSTER)) {
                logicalDag.getLogicalVertexMap().values().stream()
                        .map(LogicalVertex::getAction)
                        .filter(action -> action instanceof SinkAction)
                        .forEach(
                                sink -> {
                                    Thread.currentThread()
                                            .setContextClassLoader(
                                                    logicalVertexIdClassLoaderMap.get(
                                                            sink.getId()));
                                    JobMaster.handleSaveMode(
                                            ((SinkAction<?, ?, ?, ?>) sink).getSink(),
                                            logicalDag.isStartWithSavePoint());
                                });
                Thread.currentThread().setContextClassLoader(appClassLoader);
            }

            final Tuple2<PhysicalPlan, Map<Integer, CheckpointPlan>> planTuple =
                    PlanUtils.fromLogicalDAG(
                            logicalDag,
                            nodeEngine,
                            jobImmutableInformation,
                            initializationTimestamp,
                            executorService,
                            seaTunnelServer.getClassLoaderService(),
                            flakeIdGenerator,
                            runningJobStateIMap,
                            runningJobStateTimestampsIMap,
                            engineConfig.getQueueType(),
                            engineConfig);
            this.physicalPlan = planTuple.f0();
            this.physicalPlan.setJobMaster(this);
            this.checkpointPlanMap = planTuple.f1();
        } finally {
            // revert to app class loader, it may be changed by PlanUtils.fromLogicalDAG
            Thread.currentThread().setContextClassLoader(appClassLoader);
            for (Set<URL> urls : logicalVertexJarsList) {
                seaTunnelServer
                        .getClassLoaderService()
                        .releaseClassLoader(jobImmutableInformation.getJobId(), urls);
            }
        }
        Exception initException = null;
        try {
            this.initCheckPointManager(restart);
        } catch (Exception e) {
            initException = e;
        }
        this.initStateFuture();
        if (initException != null) {
            if (restart) {
                cancelJob();
            }
            throw initException;
        }
    }

    public void initCheckPointManager(boolean restart) {
        CheckpointStorage checkpointStorage = resolveCheckpointStorageOrFallback(restart);
        this.checkpointManager =
                new CheckpointManager(
                        jobImmutableInformation.getJobId(),
                        jobImmutableInformation.isRestoreJob() || restart,
                        jobImmutableInformation.getRestoreMode(),
                        jobImmutableInformation.getRestoreSourceJobId(),
                        restart,
                        nodeEngine,
                        this,
                        checkpointPlanMap,
                        jobCheckpointConfig,
                        checkpointStorage,
                        executorService,
                        runningJobStateIMap,
                        seaTunnelServer.getEngineContext(),
                        seaTunnelServer.getCheckpointMonitorService());
    }

    private CheckpointStorage resolveCheckpointStorageOrFallback(boolean restart) {
        if (seaTunnelServer != null && seaTunnelServer.getCheckpointService() != null) {
            CheckpointStorage storage =
                    seaTunnelServer.getCheckpointService().getCheckpointStorage();
            if (storage != null) {
                return storage;
            }
        }

        boolean checkpointEnabled =
                jobCheckpointConfig != null && jobCheckpointConfig.isCheckpointEnable();
        boolean startWithSavePoint =
                jobImmutableInformation != null
                        && (jobImmutableInformation.isRestoreJob() || restart);

        if (checkpointEnabled && startWithSavePoint) {
            throw new IllegalStateException(
                    "Checkpoint is enabled and job starts with savepoint, but checkpoint storage is not available");
        }

        // When checkpoint is disabled, CheckpointManager will not touch the storage. We still need
        // a non-null placeholder to avoid NPEs during job initialization (especially in local
        // example runs where SeaTunnelServer components may initialize asynchronously).
        return new UnsupportedCheckpointStorage();
    }

    private static final class UnsupportedCheckpointStorage implements CheckpointStorage {
        private static UnsupportedOperationException unavailable() {
            return new UnsupportedOperationException("Checkpoint storage is unavailable");
        }

        @Override
        public String storeCheckPoint(PipelineState state) {
            throw unavailable();
        }

        @Override
        public void asyncStoreCheckPoint(PipelineState state) {
            throw unavailable();
        }

        @Override
        public List<PipelineState> getAllCheckpoints(String jobId) {
            throw unavailable();
        }

        @Override
        public List<PipelineState> getLatestCheckpoint(String jobId) {
            throw unavailable();
        }

        @Override
        public PipelineState getLatestCheckpointByJobIdAndPipelineId(
                String jobId, String pipelineId) {
            throw unavailable();
        }

        @Override
        public List<PipelineState> getCheckpointsByJobIdAndPipelineId(
                String jobId, String pipelineId) {
            throw unavailable();
        }

        @Override
        public void deleteCheckpoint(String jobId) {
            throw unavailable();
        }

        @Override
        public PipelineState getCheckpoint(String jobId, String pipelineId, String checkpointId) {
            throw unavailable();
        }

        @Override
        public void deleteCheckpoint(String jobId, String pipelineId, String checkpointId) {
            throw unavailable();
        }

        @Override
        public void deleteCheckpoint(
                String jobId, String pipelineId, List<String> checkpointIdList) {
            throw unavailable();
        }
    }

    // TODO replace it after ReadableConfig Support parse yaml format, then use only one config to
    // read engine and env config.
    private CheckpointConfig createJobCheckpointConfig(
            CheckpointConfig defaultCheckpointConfig, JobConfig jobConfig) {
        Map<String, Object> jobEnv = jobConfig.getEnvOptions();
        CheckpointConfig jobCheckpointConfig = new CheckpointConfig();
        jobCheckpointConfig.setCheckpointTimeout(defaultCheckpointConfig.getCheckpointTimeout());
        jobCheckpointConfig.setCheckpointInterval(defaultCheckpointConfig.getCheckpointInterval());
        jobCheckpointConfig.setCheckpointMinPause(defaultCheckpointConfig.getCheckpointMinPause());
        jobCheckpointConfig.setSchemaChangeCheckpointTimeout(
                defaultCheckpointConfig.getSchemaChangeCheckpointTimeout());
        jobCheckpointConfig.setMonitorHistorySize(defaultCheckpointConfig.getMonitorHistorySize());
        jobCheckpointConfig.setRetainAfterJobCancelled(
                defaultCheckpointConfig.isRetainAfterJobCancelled());

        CheckpointStorageConfig jobCheckpointStorageConfig = new CheckpointStorageConfig();
        jobCheckpointStorageConfig.setStorage(defaultCheckpointConfig.getStorage().getStorage());
        jobCheckpointStorageConfig.setStoragePluginConfig(
                defaultCheckpointConfig.getStorage().getStoragePluginConfig());
        jobCheckpointStorageConfig.setMaxRetainedCheckpoints(
                defaultCheckpointConfig.getStorage().getMaxRetainedCheckpoints());
        jobCheckpointConfig.setStorage(jobCheckpointStorageConfig);

        Optional<Object> checkpointIntervalOptional =
                Optional.ofNullable(jobEnv.get(EnvCommonOptions.CHECKPOINT_INTERVAL.key()));
        if (checkpointIntervalOptional.isPresent()) {
            jobCheckpointConfig.setCheckpointInterval(
                    Long.parseLong(checkpointIntervalOptional.get().toString()));
        } else if (jobConfig.getJobContext().getJobMode() == BATCH) {
            LOGGER.info(
                    "in batch mode, the 'checkpoint.interval' configuration of env is missing, so checkpoint will be disabled");
            jobCheckpointConfig.setCheckpointEnable(false);
        }
        if (jobEnv.containsKey(EnvCommonOptions.CHECKPOINT_TIMEOUT.key())) {
            jobCheckpointConfig.setCheckpointTimeout(
                    Long.parseLong(
                            jobEnv.get(EnvCommonOptions.CHECKPOINT_TIMEOUT.key()).toString()));
        }
        if (jobEnv.containsKey(EnvCommonOptions.CHECKPOINT_MIN_PAUSE.key())) {
            jobCheckpointConfig.setCheckpointMinPause(
                    Long.parseLong(
                            jobEnv.get(EnvCommonOptions.CHECKPOINT_MIN_PAUSE.key()).toString()));
        }
        if (jobEnv.containsKey(EnvCommonOptions.CHECKPOINT_RETAIN_AFTER_JOB_CANCELLED.key())) {
            jobCheckpointConfig.setRetainAfterJobCancelled(
                    Boolean.parseBoolean(
                            jobEnv.get(EnvCommonOptions.CHECKPOINT_RETAIN_AFTER_JOB_CANCELLED.key())
                                    .toString()));
        }
        return jobCheckpointConfig;
    }

    public void initStateFuture() {
        jobMasterCompleteFuture = new CompletableFuture<>();
        PassiveCompletableFuture<JobResult> jobStatusFuture = physicalPlan.initStateFuture();
        jobStatusFuture.whenComplete(
                withTryCatch(
                        LOGGER,
                        (v, t) -> {
                            JobMaster.this.errorMessage = v.getError();
                            JobResult jobResult =
                                    new JobResult(physicalPlan.getJobStatus(), v.getError());
                            cleanJob();
                            jobMasterCompleteFuture.complete(jobResult);
                        }));
    }

    /**
     * Apply for all resources
     *
     * @return true if apply resources successfully, otherwise false
     */
    public boolean preApplyResources() {
        return preApplyResources(null);
    }

    /**
     * Apply for resources
     *
     * @return true if apply resources successfully, otherwise false
     */
    public boolean preApplyResources(SubPlan subPlan) {
        AbstractResourceManager abstractResourceManager = (AbstractResourceManager) resourceManager;
        abstractResourceManager.beginWorkerProfileRefreshRound();
        try {
            return preApplyResourcesInRound(subPlan);
        } finally {
            abstractResourceManager.endWorkerProfileRefreshRound();
        }
    }

    private boolean preApplyResourcesInRound(SubPlan subPlan) {

        // When starting to apply for task resources, reset this job's slot allocation bookkeeping.
        // Mainly used in two scenarios:
        // 1. When based on the SYSTEM_LOAD strategy, the system load cannot change dynamically, and
        // the resources used by each slot need to be calculated and inferred
        // 2. When based on the SLOT_RATIO strategy, registerWorker is not updated in real time, and
        // is used to record the slot application status
        //
        // The strategy instance is shared by every job on the master, and its bookkeeping is
        // scoped per job, so this only drops the counters of the job being pre-applied. Replacing
        // a global map here used to wipe the in-flight counters of every other job. The key is the
        // job, not the pipeline: a single-pipeline pre-apply still drops the provisional counters
        // this job's other pipelines recorded, which is the pre-existing behavior.
        resourceManager.resetSlotAllocationState(jobImmutableInformation.getJobId());

        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures =
                new HashMap<>();
        // Value-based membership (SlotProfile#equals keys on worker+slotID+sequence) so the
        // cleanup filter below still excludes a reused slot even if a future code path re-reads
        // or copies the profile between pre-apply and cleanup, instead of relying on the exact
        // object instance surviving unchanged.
        Set<SlotProfile> reusedSlotProfiles = new HashSet<>();

        boolean isSubPlan = Objects.nonNull(subPlan);

        if (isSubPlan) {
            preApplyResourcesForSubPlan(
                    subPlan, preApplyResourceFutures, reusedSlotProfiles, false);
        } else {
            preApplyResourcesForAll(preApplyResourceFutures, reusedSlotProfiles);
        }

        AtomicLong successCount = new AtomicLong(0);
        AtomicLong failedCount = new AtomicLong(0);

        boolean enoughResource =
                preApplyResourceFutures.values().stream()
                                .filter(
                                        value -> {
                                            try {
                                                if (value != null && value.join() != null) {
                                                    successCount.incrementAndGet();
                                                    return true;
                                                }
                                                failedCount.incrementAndGet();
                                                return false;
                                            } catch (CompletionException e) {
                                                long failed = failedCount.incrementAndGet();
                                                LOGGER.warning(
                                                        String.format(
                                                                "Pre resource application failed for job: %s, success: %d, failed: %d/%d, error: %s",
                                                                jobImmutableInformation.getJobId(),
                                                                successCount.get(),
                                                                failed,
                                                                preApplyResourceFutures.size(),
                                                                e.getCause() != null
                                                                        ? e.getCause().getMessage()
                                                                        : e.getMessage()));
                                                return false;
                                            }
                                        })
                                .count()
                        == preApplyResourceFutures.size();

        if (enoughResource) {
            for (Map.Entry<TaskGroupLocation, CompletableFuture<SlotProfile>> entry :
                    preApplyResourceFutures.entrySet()) {
                try {
                    Address worker = entry.getValue().get().getWorker();
                    historyExecutionAddress.add(
                            new ExecutionAddress(worker.getHost(), worker.getPort()));

                } catch (Exception e) {
                    LOGGER.warning("history execution plan add worker failed", e);
                }
            }
            if (isSubPlan) {
                // SubPlan applies for resources separately and needs to be merged into the entire
                // job's resources
                physicalPlan.getPreApplyResourceFutures().putAll(preApplyResourceFutures);
            } else {
                // Adequate resources, pass on resources to the plan
                physicalPlan.setPreApplyResourceFutures(preApplyResourceFutures);
            }
            // Retained slots are valid only for the first successful allocation after failover.
            // A later pipeline retry must obtain a fresh allocation instead of reusing them.
            masterFailoverRestore = false;
        } else {
            // Release the resource that has been applied
            try {
                RetryUtils.retryWithException(
                        () -> {
                            resourceManager
                                    .releaseResources(
                                            jobImmutableInformation.getJobId(),
                                            preApplyResourceFutures.values().stream()
                                                    .filter(
                                                            value -> {
                                                                try {
                                                                    return value != null
                                                                            && value.join() != null;
                                                                } catch (CompletionException e) {
                                                                    LOGGER.warning(
                                                                            String.format(
                                                                                    "Filtering failed resource for job %s during release: %s",
                                                                                    jobImmutableInformation
                                                                                            .getJobId(),
                                                                                    e.getCause()
                                                                                                    != null
                                                                                            ? e.getCause()
                                                                                                    .getMessage()
                                                                                            : e
                                                                                                    .getMessage()));
                                                                    return false;
                                                                }
                                                            })
                                                    .map(CompletableFuture::join)
                                                    .filter(
                                                            slotProfile ->
                                                                    !reusedSlotProfiles.contains(
                                                                            slotProfile))
                                                    .collect(Collectors.toList()))
                                    .join();
                            return null;
                        },
                        new RetryUtils.RetryMaterial(
                                Constant.OPERATION_RETRY_TIME,
                                true,
                                ExceptionUtil::isOperationNeedRetryException,
                                Constant.OPERATION_RETRY_SLEEP));
            } catch (Exception e) {
                LOGGER.warning(
                        String.format(
                                "Pre resource application failed %s",
                                ExceptionUtils.getMessage(e)));
            }
        }
        return enoughResource;
    }

    /**
     * Pre-applies resources for every pipeline in this job.
     *
     * <p>Both maps are populated in place; there is nothing to return because the caller already
     * holds the references it passed in.
     *
     * @param preApplyResourceFutures target map for each task group's resource future, mutated in
     *     place
     * @param reusedSlotProfiles set collecting slots retained from the previous master; these slots
     *     must not be released when part of the pre-apply operation fails
     */
    private void preApplyResourcesForAll(
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures,
            Set<SlotProfile> reusedSlotProfiles) {
        for (SubPlan subPlan : physicalPlan.getPipelineList()) {
            // A running pipeline resumes its current attempt after master failover. Finished task
            // groups are not deployed again unless the pipeline is later restarted.
            boolean skipFinishedGroups =
                    masterFailoverRestore
                            && PipelineStatus.RUNNING.equals(subPlan.getPipelineState());
            preApplyResourcesForSubPlan(
                    subPlan, preApplyResourceFutures, reusedSlotProfiles, skipFinishedGroups);
        }
    }

    /**
     * Pre-applies resources for one pipeline.
     *
     * @param subPlan pipeline whose task groups need resources
     * @param preApplyResourceFutures target map for each task group's resource future, mutated in
     *     place
     * @param reusedSlotProfiles set collecting slots retained from the previous master; these slots
     *     must not be released when part of the pre-apply operation fails
     * @param skipFinishedGroups whether groups finished in the current attempt need no slot
     */
    private void preApplyResourcesForSubPlan(
            SubPlan subPlan,
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures,
            Set<SlotProfile> reusedSlotProfiles,
            boolean skipFinishedGroups) {

        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> coordinatorFutures = new HashMap<>();
        subPlan.getCoordinatorVertexList().stream()
                .filter(
                        vertex ->
                                !skipFinishedGroups
                                        || vertex.getExecutionState() != ExecutionState.FINISHED)
                .forEach(
                        coordinator -> {
                            SlotProfile reusableSlot =
                                    getReusableSlot(coordinator.getTaskGroupLocation());
                            coordinatorFutures.put(
                                    coordinator.getTaskGroupLocation(),
                                    reusableSlot == null
                                            ? ResourceUtils.applyResourceForTask(
                                                    resourceManager, coordinator, subPlan.getTags())
                                            : CompletableFuture.completedFuture(reusableSlot));
                            if (reusableSlot != null) {
                                reusedSlotProfiles.add(reusableSlot);
                            }
                        });

        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> taskFutures = new HashMap<>();
        subPlan.getPhysicalVertexList().stream()
                .filter(
                        vertex ->
                                !skipFinishedGroups
                                        || vertex.getExecutionState() != ExecutionState.FINISHED)
                .forEach(
                        task -> {
                            SlotProfile reusableSlot = getReusableSlot(task.getTaskGroupLocation());
                            taskFutures.put(
                                    task.getTaskGroupLocation(),
                                    reusableSlot == null
                                            ? ResourceUtils.applyResourceForTask(
                                                    resourceManager, task, subPlan.getTags())
                                            : CompletableFuture.completedFuture(reusableSlot));
                            if (reusableSlot != null) {
                                reusedSlotProfiles.add(reusableSlot);
                            }
                        });

        preApplyResourceFutures.putAll(coordinatorFutures);
        preApplyResourceFutures.putAll(taskFutures);
        LOGGER.fine("preApplyResourceFutures size: " + preApplyResourceFutures.size());
    }

    /**
     * Reuses an active slot retained by a Worker while the active master was unavailable.
     *
     * <p>The slot-to-task mapping is stored in Hazelcast before task deployment. After a master
     * failover, requesting those slots again cannot succeed with fixed slots because Workers still
     * own them for this job. A slot is reused only after the current ResourceManager confirms that
     * the Worker still has the matching allocation sequence and that the slot's owner job ID still
     * matches this job (see {@link ResourceManager#slotActiveCheck}).
     *
     * @param taskGroupLocation task group whose previously persisted slot assignment is checked
     * @return the persisted {@link SlotProfile} if the Worker still actively holds it for this job,
     *     or {@code null} if this is not a post-failover restore or the slot is no longer valid
     */
    private SlotProfile getReusableSlot(TaskGroupLocation taskGroupLocation) {
        if (!masterFailoverRestore) {
            return null;
        }
        SlotProfile slotProfile = getOwnedSlotProfiles(taskGroupLocation);
        return slotProfile != null && resourceManager.slotActiveCheck(slotProfile)
                ? slotProfile
                : null;
    }

    public void run() {
        try {
            physicalPlan.startJob();
        } catch (Throwable e) {
            LOGGER.severe(
                    String.format(
                            "Job %s (%s) run error with: %s",
                            physicalPlan.getJobImmutableInformation().getJobConfig().getName(),
                            physicalPlan.getJobImmutableInformation().getJobId(),
                            ExceptionUtils.getMessage(e)));
        } finally {
            jobMasterCompleteFuture.join();
            if (engineConfig.getConnectorJarStorageConfig().getEnable()) {
                List<ConnectorJarIdentifier> pluginJarIdentifiers =
                        jobImmutableInformation.getPluginJarIdentifiers();
                seaTunnelServer
                        .getConnectorPackageService()
                        .cleanUpWhenJobFinished(
                                jobImmutableInformation.getJobId(), pluginJarIdentifiers);
            }
        }
    }

    public static void handleSaveMode(SeaTunnelSink sink, boolean isStartWithSavePoint) {
        if (sink instanceof SupportSaveMode) {
            Optional<SaveModeHandler> saveModeHandler =
                    ((SupportSaveMode) sink).getSaveModeHandler();
            if (saveModeHandler.isPresent()) {
                try (SaveModeHandler handler = saveModeHandler.get()) {
                    handler.open();
                    if (!isStartWithSavePoint) {
                        new SaveModeExecuteWrapper(handler).execute();
                    } else {
                        handler.handleSchemaSaveModeWithRestore();
                    }
                } catch (Exception e) {
                    throw new SeaTunnelRuntimeException(HANDLE_SAVE_MODE_FAILED, e);
                }
            }
        } else if (sink instanceof MultiTableSink) {
            MultiTableSink multiTableSink = (MultiTableSink) sink;
            Map<TablePath, SeaTunnelSink> sinks = multiTableSink.getSinks();
            if (!multiTableSink.getFailurePolicy().continueOtherTables()) {
                for (SeaTunnelSink seaTunnelSink : sinks.values()) {
                    handleSaveMode(seaTunnelSink, isStartWithSavePoint);
                }
                return;
            }

            List<MultiTableFailedTable> failedTables = new ArrayList<>();
            for (Map.Entry<TablePath, SeaTunnelSink> entry : new ArrayList<>(sinks.entrySet())) {
                try {
                    handleSaveMode(entry.getValue(), isStartWithSavePoint);
                } catch (RuntimeException error) {
                    MultiTableFailedTable failedTable =
                            MultiTableFailureHelper.buildFailedTable(
                                    entry.getKey().getFullName(),
                                    MultiTableFailurePhase.SAVE_MODE,
                                    entry.getValue().getPluginName(),
                                    error);
                    failedTables.add(failedTable);
                    LOGGER.warning(
                            "Skip failed sink table during cluster save mode: "
                                    + MultiTableFailureHelper.formatFailedTableLine(failedTable),
                            error);
                }
            }
            if (failedTables.isEmpty()) {
                return;
            }

            failedTables.forEach(
                    failedTable ->
                            multiTableSink.removeSink(TablePath.of(failedTable.getTablePath())));
            multiTableSink.registerInitialFailedTables(failedTables);
            if (multiTableSink.getSinks().isEmpty()) {
                throw new SeaTunnelRuntimeException(
                        HANDLE_SAVE_MODE_FAILED,
                        new IllegalStateException(
                                MultiTableFailureHelper.formatFailedTableSummary(
                                        "All candidate sink tables were skipped during cluster save mode.",
                                        failedTables)));
            }
        }
    }

    public void handleCheckpointError(long pipelineId, boolean neverRestore) {
        if (neverRestore) {
            this.neverNeedRestore();
        }
        this.physicalPlan
                .getPipelineList()
                .forEach(
                        pipeline -> {
                            if (pipeline.getPipelineLocation().getPipelineId() == pipelineId) {
                                pipeline.handleCheckpointError();
                            }
                        });
    }

    private JobCleanupRecord createJobCleanupRecord() {
        Long jobId = getJobImmutableInformation().getJobId();
        Set<Object> stateKeys = new LinkedHashSet<>();
        Set<Object> timestampKeys = new LinkedHashSet<>();
        stateKeys.add(jobId);
        timestampKeys.add(jobId);

        getPhysicalPlan()
                .getPipelineList()
                .forEach(
                        pipeline -> {
                            stateKeys.add(pipeline.getPipelineLocation());
                            timestampKeys.add(pipeline.getPipelineLocation());
                            pipeline.getCoordinatorVertexList()
                                    .forEach(
                                            coordinator -> {
                                                stateKeys.add(coordinator.getTaskGroupLocation());
                                                timestampKeys.add(
                                                        coordinator.getTaskGroupLocation());
                                            });

                            pipeline.getPhysicalVertexList()
                                    .forEach(
                                            task -> {
                                                stateKeys.add(task.getTaskGroupLocation());
                                                timestampKeys.add(task.getTaskGroupLocation());
                                            });

                            if (checkpointManager != null) {
                                CheckpointCoordinator checkpointCoordinator =
                                        checkpointManager.getCheckpointCoordinator(
                                                pipeline.getPipelineId());
                                stateKeys.add(checkpointCoordinator.getCheckpointStateImapKey());
                                stateKeys.add(checkpointCoordinator.getReadyToCloseImapKey());
                            }
                        });
        return new JobCleanupRecord(
                initializationTimestamp,
                physicalPlan.getJobStatus(),
                stateKeys,
                timestampKeys,
                System.currentTimeMillis());
    }

    private void scheduleRemoveJobStateMaps() {
        Long jobId = getJobImmutableInformation().getJobId();
        JobCleanupRecord cleanupRecord = createJobCleanupRecord();
        IMap<Long, JobCleanupRecord> pendingJobCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_JOB_CLEANUP);
        pendingJobCleanupIMap.put(jobId, cleanupRecord);

        CoordinatorService coordinatorService = seaTunnelServer.getCoordinatorService();
        if (coordinatorService == null) {
            LOGGER.warning(String.format("Skip delayed cleanup scheduling for job %s", jobId));
            return;
        }
        coordinatorService.schedulePendingJobCleanup(jobId, cleanupRecord);
    }

    /**
     * Lazily build and cache {@link JobDAGInfo} for REST/UI callers.
     *
     * <p>This uses the classic double-check locking pattern with a {@code volatile} field to avoid
     * repeated expensive DAG reconstruction while keeping the hot path lock-free after
     * initialization.
     *
     * <p>Thread-safety notes:
     *
     * <ul>
     *   <li>{@code jobDAGInfo} is {@code volatile}, so once assigned, all threads will observe the
     *       fully constructed reference.
     *   <li>The initialization is guarded by {@code synchronized (this)} to ensure at most one
     *       build happens.
     * </ul>
     */
    public JobDAGInfo getJobDAGInfo() {
        JobDAGInfo local = jobDAGInfo;
        if (local == null) {
            synchronized (this) {
                local = jobDAGInfo;
                if (local == null) {
                    local =
                            DAGUtils.getJobDAGInfo(
                                    logicalDag,
                                    jobImmutableInformation,
                                    engineConfig,
                                    isPhysicalDAGInfo,
                                    new ExecutionAddress(
                                            this.nodeEngine.getThisAddress().getHost(),
                                            this.nodeEngine.getThisAddress().getPort()),
                                    historyExecutionAddress);
                    jobDAGInfo = local;
                }
            }
        }
        return local;
    }

    public void releaseTaskGroupResource(
            PipelineLocation pipelineLocation, TaskGroupLocation taskGroupLocation) {
        Map<TaskGroupLocation, SlotProfile> taskGroupLocationSlotProfileMap =
                ownedSlotProfilesIMap.get(pipelineLocation);
        if (taskGroupLocationSlotProfileMap == null) {
            return;
        }
        SlotProfile taskGroupSlotProfile = taskGroupLocationSlotProfileMap.get(taskGroupLocation);
        if (taskGroupSlotProfile == null) {
            return;
        }

        try {
            RetryUtils.retryWithException(
                    () -> {
                        LOGGER.info(
                                String.format(
                                        "release the task group resource %s", taskGroupLocation));

                        resourceManager
                                .releaseResources(
                                        jobImmutableInformation.getJobId(),
                                        Collections.singletonList(taskGroupSlotProfile))
                                .join();
                        releasedSlotWhenTaskGroupFinished
                                .computeIfAbsent(
                                        pipelineLocation.getPipelineId(),
                                        k -> new CopyOnWriteArrayList<>())
                                .add(taskGroupSlotProfile);
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            LOGGER.warning(
                    String.format(
                            "release the task group resource failed %s, with exception: %s ",
                            taskGroupLocation, ExceptionUtils.getMessage(e)));
        }
    }

    public void releasePipelineResource(SubPlan subPlan) {
        try {
            Map<TaskGroupLocation, SlotProfile> taskGroupLocationSlotProfileMap =
                    ownedSlotProfilesIMap.get(subPlan.getPipelineLocation());
            if (taskGroupLocationSlotProfileMap == null) {
                return;
            }
            List<SlotProfile> alreadyReleased = new ArrayList<>();
            if (releasedSlotWhenTaskGroupFinished.containsKey(subPlan.getPipelineId())) {
                alreadyReleased.addAll(
                        releasedSlotWhenTaskGroupFinished.get(subPlan.getPipelineId()));
            }

            RetryUtils.retryWithException(
                    () -> {
                        LOGGER.info(
                                String.format(
                                        "release the pipeline %s resource",
                                        subPlan.getPipelineFullName()));
                        resourceManager
                                .releaseResources(
                                        jobImmutableInformation.getJobId(),
                                        taskGroupLocationSlotProfileMap.values().stream()
                                                .filter(p -> !alreadyReleased.contains(p))
                                                .collect(Collectors.toList()))
                                .join();
                        ownedSlotProfilesIMap.remove(subPlan.getPipelineLocation());
                        releasedSlotWhenTaskGroupFinished.remove(subPlan.getPipelineId());
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            exception -> ExceptionUtil.isOperationNeedRetryException(exception),
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            LOGGER.warning(
                    String.format(
                            "release the pipeline %s resource failed, with exception: %s ",
                            subPlan.getPipelineFullName(), ExceptionUtils.getMessage(e)));
        }
    }

    public void cleanJob() {
        checkpointManager.clearCheckpointIfNeed(physicalPlan.getJobStatus());
        jobHistoryService.storeJobInfo(jobImmutableInformation.getJobId(), getJobDAGInfo());
        jobHistoryService.storeFinishedJobState(this);
        // The job cannot allocate again, so drop its job-scoped allocation bookkeeping.
        resourceManager.resetSlotAllocationState(jobImmutableInformation.getJobId());
        scheduleRemoveJobStateMaps();
    }

    public void storeJobEndState() {
        jobHistoryService.storeFinishedJobState(this);
    }

    public Address queryTaskGroupAddress(TaskGroupLocation taskGroupLocation) {

        PipelineLocation pipelineLocation =
                new PipelineLocation(
                        taskGroupLocation.getJobId(), taskGroupLocation.getPipelineId());

        Map<TaskGroupLocation, SlotProfile> taskGroupLocationSlotProfileMap =
                ownedSlotProfilesIMap.get(pipelineLocation);

        if (null != taskGroupLocationSlotProfileMap) {
            SlotProfile slotProfile = taskGroupLocationSlotProfileMap.get(taskGroupLocation);
            if (null != slotProfile) {
                return slotProfile.getWorker();
            }
        }
        throw new IllegalArgumentException(
                "can't find task group address from taskGroupLocation: " + taskGroupLocation);
    }

    public synchronized void cancelJob() {
        physicalPlan.cancelJob();
    }

    public synchronized void stopJob() {
        physicalPlan.stopJob();
    }

    public ResourceManager getResourceManager() {
        return resourceManager;
    }

    public CheckpointManager getCheckpointManager() {
        return checkpointManager;
    }

    /**
     * Returns the restored logical DAG used to build this job's physical execution plan.
     *
     * @return logical DAG, or {@code null} before job initialization
     */
    public LogicalDag getLogicalDag() {
        return logicalDag;
    }

    /**
     * Returns the history service used to read terminal job metrics.
     *
     * @return job history service
     */
    public JobHistoryService getJobHistoryService() {
        return jobHistoryService;
    }

    /**
     * Resolves job lineage settings from the job, environment, and cluster configuration.
     *
     * <p>A local or test-created {@code JobMaster} can have no engine configuration. In that case
     * the cluster layer is treated as empty and the lineage defaults remain disabled.
     *
     * <p>The result is cached because this is reached from the checkpoint completion callback,
     * where resolving repeats several map probes and allocations per option for what is a constant:
     * none of the three layers change over a job master's lifetime. Two callers racing the first
     * resolution both get an equivalent configuration, so no locking is needed.
     *
     * <p>When reporting is enabled, the job timeout and retry count must stay within the
     * administrator caps. Those caps come from {@link LineageConfig#trustedTimeoutMs} and {@link
     * LineageConfig#trustedRetryTimes}, which read the process environment and cluster
     * configuration even when that configuration leaves reporting disabled. {@link
     * LineageConfig#resolve} replaces a disabled configuration with defaults, so it cannot supply
     * the cap. A job that leaves reporting disabled does not use the shared lineage pool and is not
     * checked against the cap; a disabled resolution also leaves a bad environment timeout unable
     * to fail that job.
     *
     * @return resolved lineage configuration
     */
    public LineageConfig resolveLineageConfig() {
        LineageConfig resolved = lineageConfig;
        if (resolved != null) {
            return resolved;
        }
        Map<String, Object> clusterOptions =
                engineConfig == null || engineConfig.getLineageOptions() == null
                        ? Collections.emptyMap()
                        : engineConfig.getLineageOptions();
        Map<String, String> environment = System.getenv();
        resolved =
                LineageConfig.resolve(
                        jobImmutableInformation.getJobConfig().getEnvOptions(),
                        clusterOptions,
                        environment);
        if (resolved.enabled()) {
            int timeoutLimit = LineageConfig.trustedTimeoutMs(clusterOptions, environment);
            int retryLimit = LineageConfig.trustedRetryTimes(clusterOptions, environment);
            if (resolved.timeoutMs() > timeoutLimit) {
                throw new IllegalArgumentException(
                        LineageConfig.TIMEOUT_MS + " exceeds the environment or cluster limit");
            }
            if (resolved.retryTimes() > retryLimit) {
                throw new IllegalArgumentException(
                        LineageConfig.RETRY_TIMES + " exceeds the environment or cluster limit");
            }
        }
        lineageConfig = resolved;
        return resolved;
    }

    /**
     * Returns the lineage attempt discriminator for this job master lifecycle.
     *
     * <p>Fresh submissions retain the original run identity. Engine restarts and savepoint or
     * checkpoint restores receive distinct prefixes, so each lifecycle is represented as a separate
     * OpenLineage run.
     *
     * <p>The discriminator is derived from {@code initializationTimestamp} rather than from a
     * random value on purpose: the run ID must stay recomputable from job facts alone, so that an
     * operator can derive it offline and query the receiver for that run. A random attempt would
     * make the run ID observable only in the emitted events themselves.
     *
     * @return attempt discriminator, or {@code null} for a fresh submission
     */
    public String getLineageAttempt() {
        if (restart) {
            return "restart-" + initializationTimestamp;
        }
        if (jobImmutableInformation != null && jobImmutableInformation.isRestoreJob()) {
            return "restore-"
                    + jobImmutableInformation.getRestoreMode().name().toLowerCase(Locale.ROOT)
                    + "-"
                    + initializationTimestamp;
        }
        return null;
    }

    /** Reports a checkpoint-triggered lineage heartbeat for a streaming pipeline. */
    public void reportLineageHeartbeat() {
        ZetaLineageReporter.reportHeartbeat(this);
    }

    /**
     * Returns the current cumulative metrics collected from active task groups for lineage
     * heartbeats.
     *
     * <p>Terminal events use the finished history copy because task groups may already have been
     * cleaned up. Heartbeats are emitted while the task groups are active and therefore read the
     * current counters.
     *
     * @return current cumulative job metrics
     */
    public JobMetrics getCurrentJobMetricsForLineage() {
        Map<Address, List<TaskGroupLocation>> workers = new HashMap<>();
        currentTaskGroupLocations()
                .forEach(
                        (location, address) ->
                                workers.computeIfAbsent(address, key -> new ArrayList<>())
                                        .add(location));
        Map<Address, InvocationFuture<Object>> futures = new LinkedHashMap<>();
        long deadline =
                System.nanoTime()
                        + TimeUnit.MILLISECONDS.toNanos(resolveLineageConfig().timeoutMs());
        List<RawJobMetrics> metrics = new ArrayList<>();
        try {
            for (Map.Entry<Address, List<TaskGroupLocation>> worker : workers.entrySet()) {
                if (nodeEngine.getClusterService().getMember(worker.getKey()) == null) {
                    throw new IllegalStateException("metrics worker is no longer a cluster member");
                }
                futures.put(
                        worker.getKey(),
                        NodeEngineUtil.sendOperationToMemberNode(
                                nodeEngine,
                                new GetTaskGroupMetricsOperation(worker.getValue()),
                                worker.getKey()));
            }
            for (InvocationFuture<Object> future : futures.values()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new TimeoutException("lineage metrics deadline exceeded");
                }
                RawJobMetrics result = (RawJobMetrics) future.get(remaining, TimeUnit.NANOSECONDS);
                if (result == null) {
                    throw new IllegalStateException("metrics worker returned no counters");
                }
                metrics.add(result);
            }
            return JobMetricsUtil.toJobMetrics(metrics);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            LOGGER.warning(
                    "Omitting incomplete lineage metrics for job "
                            + jobId
                            + ": collection interrupted");
        } catch (Exception error) {
            LOGGER.warning(
                    "Omitting incomplete lineage metrics for job "
                            + jobId
                            + " from workers "
                            + workers.keySet()
                            + " ("
                            + error.getClass().getSimpleName()
                            + ")");
        }
        return null;
    }

    /** Returns the job-wide timestamp of the last emitted lineage heartbeat. */
    AtomicLong getLineageHeartbeatTime() {
        return lineageHeartbeatTime;
    }

    /**
     * Runs a lineage emission off the calling thread.
     *
     * <p>Emission performs a blocking HTTP request. {@code timeoutMs} is applied as per-phase
     * inactivity limits rather than one wall-clock deadline for the whole send; retries and backoff
     * add further delay, so {@code (retryTimes + 1) * timeoutMs} is not a hard total abort bound.
     * Its two call sites are a completed checkpoint and a job state transition, both of which hold
     * engine state that must not wait on an unreachable lineage receiver, so the send is handed to
     * the dedicated lineage emission executor instead of the shared coordinator pool.
     *
     * <p>Emissions are queued and drained one at a time rather than submitted independently because
     * OpenLineage runs are ordered: a COMPLETE that overtakes its own START, or a heartbeat that
     * overtakes a COMPLETE, leaves the receiver holding the wrong final state for the run. The
     * queue keeps one job's events in submission order. Once a worker starts a job, it drains its
     * pending events without competing for another queue slot that could discard its terminal
     * event.
     *
     * @param emission the emission to run; a failure it raises is logged rather than propagated, so
     *     the next queued emission still runs
     */
    public void submitLineageEmission(Runnable emission) {
        submitLineageEmission(emission, LineageEventType.START);
    }

    /** Queues an event; RUNNING events are coalescible and may be evicted for lifecycle events. */
    public void submitLineageEmission(Runnable emission, LineageEventType type) {
        synchronized (lineageEmissionLock) {
            lineageEmissions.removeIf(item -> item.type == LineageEventType.RUNNING);
            lineageEmissions.add(new LineageEmission(emission, type));
            if (drainingLineageEmissions) {
                return;
            }
            drainingLineageEmissions = true;
        }
        scheduleLineageDrain();
    }

    private void scheduleLineageDrain() {
        LineageDrain task = new LineageDrain();
        try {
            lineageEmissionExecutor.execute(task);
        } catch (RejectedExecutionException rejected) {
            boolean lifecyclePending;
            List<LineageEventType> dropped = null;
            synchronized (lineageEmissionLock) {
                lifecyclePending =
                        lineageEmissions.stream()
                                .anyMatch(item -> item.type != LineageEventType.RUNNING);
                if (!lifecyclePending) {
                    dropped =
                            lineageEmissions.stream()
                                    .map(item -> item.type)
                                    .collect(Collectors.toList());
                    lineageEmissions.clear();
                    drainingLineageEmissions = false;
                }
            }
            if (lifecyclePending && lineageEmissionExecutor instanceof ThreadPoolExecutor) {
                ThreadPoolExecutor executor = (ThreadPoolExecutor) lineageEmissionExecutor;
                for (Runnable queued : executor.getQueue()) {
                    if (queued instanceof JobMaster.LineageDrain
                            && ((LineageDrain) queued).evictHeartbeat(executor.getQueue())) {
                        try {
                            executor.execute(task);
                            return;
                        } catch (RejectedExecutionException ignored) {
                            break;
                        }
                    }
                }
                // A running drain may have freed a slot while the queue was inspected.
                try {
                    executor.execute(task);
                    return;
                } catch (RejectedExecutionException ignored) {
                    // The queue is still full or the executor has stopped.
                }
            }
            if (dropped == null) {
                synchronized (lineageEmissionLock) {
                    dropped =
                            lineageEmissions.stream()
                                    .map(item -> item.type)
                                    .collect(Collectors.toList());
                    lineageEmissions.clear();
                    drainingLineageEmissions = false;
                }
            }
            // Dropped events have to be visible: reporting is enabled, so silence here is
            // indistinguishable from a job that simply produced no lineage.
            LOGGER.warning(
                    "Dropped "
                            + dropped
                            + " lineage event(s) for job "
                            + jobId
                            + ": the lineage emission executor is full or shut down");
        }
    }

    private final class LineageDrain implements Runnable {
        @Override
        public void run() {
            drainLineageEmissions();
        }

        private boolean evictHeartbeat(BlockingQueue<Runnable> queue) {
            synchronized (lineageEmissionLock) {
                if (lineageEmissions.isEmpty()
                        || lineageEmissions.stream()
                                .anyMatch(item -> item.type != LineageEventType.RUNNING)
                        || !queue.remove(this)) {
                    return false;
                }
                lineageEmissions.clear();
                drainingLineageEmissions = false;
                LOGGER.warning(
                        "Dropped queued RUNNING lineage event for job "
                                + jobId
                                + ": the lineage emission executor is full");
                return true;
            }
        }
    }

    /** Sends one event and requeues the job if more events remain. */
    private void drainLineageEmissions() {
        while (true) {
            LineageEmission emission;
            synchronized (lineageEmissionLock) {
                emission = lineageEmissions.poll();
                if (emission == null) {
                    drainingLineageEmissions = false;
                    return;
                }
            }
            try {
                emission.task.run();
            } catch (VirtualMachineError error) {
                throw error;
            } catch (Throwable error) {
                LOGGER.warning("Failed to emit a lineage event for job " + jobId, error);
            }
        }
    }

    public PassiveCompletableFuture<JobResult> getJobMasterCompleteFuture() {
        return new PassiveCompletableFuture<>(jobMasterCompleteFuture);
    }

    public JobImmutableInformation getJobImmutableInformation() {
        return jobImmutableInformation;
    }

    public Long getStateTimestamp(@NonNull JobStatus jobStatus) {
        return physicalPlan.getStateTimestamp(jobStatus);
    }

    public JobStatus getJobStatus() {
        return physicalPlan.getJobStatus();
    }

    public List<RawJobMetrics> getCurrJobMetrics() {
        return getCurrJobMetrics(currentTaskGroupLocations());
    }

    private Map<TaskGroupLocation, Address> currentTaskGroupLocations() {
        Map<TaskGroupLocation, Address> taskGroupLocationSlotProfileMap = new HashMap<>();

        ownedSlotProfilesIMap.forEach(
                (pipelineLocation, map) -> {
                    if (pipelineLocation.getJobId()
                            == this.getJobImmutableInformation().getJobId()) {
                        map.forEach(
                                (taskGroupLocation, slotProfile) -> {
                                    if (taskGroupLocation.getJobId()
                                            == this.getJobImmutableInformation().getJobId()) {
                                        taskGroupLocationSlotProfileMap.put(
                                                taskGroupLocation, slotProfile.getWorker());
                                    }
                                });
                    }
                });
        return taskGroupLocationSlotProfileMap;
    }

    public List<RawJobMetrics> getCurrJobMetrics(List<PipelineLocation> pipelineLocations) {
        Map<TaskGroupLocation, Address> taskGroupLocationSlotProfileMap = new HashMap<>();

        ownedSlotProfilesIMap.forEach(
                (pipelineLocation, map) -> {
                    if (pipelineLocations.contains(pipelineLocation)) {
                        map.forEach(
                                (taskGroupLocation, slotProfile) -> {
                                    if (taskGroupLocation.getJobId()
                                            == this.getJobImmutableInformation().getJobId()) {
                                        taskGroupLocationSlotProfileMap.put(
                                                taskGroupLocation, slotProfile.getWorker());
                                    }
                                });
                    }
                });
        return getCurrJobMetrics(taskGroupLocationSlotProfileMap);
    }

    public List<RawJobMetrics> getCurrJobMetrics(
            Map<TaskGroupLocation, Address> taskGroupLocationSlotProfileMap) {
        Map<Address, List<TaskGroupLocation>> taskGroupLocationMap = new HashMap<>();

        for (Map.Entry<TaskGroupLocation, Address> entry :
                taskGroupLocationSlotProfileMap.entrySet()) {
            taskGroupLocationMap
                    .computeIfAbsent(entry.getValue(), k -> new ArrayList<>())
                    .add(entry.getKey());
        }
        List<RawJobMetrics> metrics = new ArrayList<>();
        taskGroupLocationMap.forEach(
                (address, taskGroupLocations) -> {
                    try {
                        if (nodeEngine.getClusterService().getMember(address) != null) {
                            RawJobMetrics rawJobMetrics =
                                    (RawJobMetrics)
                                            NodeEngineUtil.sendOperationToMemberNode(
                                                            nodeEngine,
                                                            new GetTaskGroupMetricsOperation(
                                                                    taskGroupLocations),
                                                            address)
                                                    .get();
                            metrics.add(rawJobMetrics);
                        }
                    }
                    // HazelcastInstanceNotActiveException. It means that the node is
                    // offline, so waiting for the taskGroup to restore can be successful
                    catch (HazelcastInstanceNotActiveException e) {
                        LOGGER.warning(
                                String.format(
                                        "%s get current job metrics with exception: %s.",
                                        Arrays.toString(taskGroupLocations.toArray()),
                                        ExceptionUtils.getMessage(e)));
                    } catch (Exception e) {
                        throw new SeaTunnelEngineException(ExceptionUtils.getMessage(e));
                    }
                });
        return metrics;
    }

    public void savePipelineMetricsToHistory(PipelineLocation pipelineLocation) {
        List<RawJobMetrics> currJobMetrics =
                this.getCurrJobMetrics(Collections.singletonList(pipelineLocation));
        JobMetrics jobMetrics = JobMetricsUtil.toJobMetrics(currJobMetrics);
        long jobId = this.getJobImmutableInformation().getJobId();
        synchronized (metricsLock) {
            jobHistoryService.storeFinishedPipelineMetrics(jobId, jobMetrics);
        }
        // Clean TaskGroupContext for TaskExecutionServer
        this.cleanTaskGroupContext(pipelineLocation);
    }

    public void enqueuePipelineCleanupIfNeeded(
            PipelineLocation pipelineLocation, PipelineStatus pipelineStatus) {
        if (pipelineLocation == null || pipelineStatus == null) {
            return;
        }
        boolean savepointEnd =
                PipelineStatus.FINISHED.equals(pipelineStatus)
                        && checkpointManager != null
                        && checkpointManager.isPipelineSavePointEnd(pipelineLocation);
        // Failed pipelines also need cleanup so their distributed metrics do not leak into later
        // task recovery or re-submission flows.
        boolean shouldCleanup =
                PipelineStatus.FAILED.equals(pipelineStatus)
                        || PipelineStatus.CANCELED.equals(pipelineStatus)
                        || (PipelineStatus.FINISHED.equals(pipelineStatus) && !savepointEnd);
        if (!shouldCleanup) {
            return;
        }

        Map<TaskGroupLocation, SlotProfile> slotProfileMap =
                ownedSlotProfilesIMap.get(pipelineLocation);
        Map<TaskGroupLocation, Address> taskGroups = new HashMap<>();
        if (slotProfileMap != null) {
            slotProfileMap.forEach(
                    (taskGroupLocation, slotProfile) ->
                            taskGroups.put(taskGroupLocation, slotProfile.getWorker()));
        }

        IMap<PipelineLocation, PipelineCleanupRecord> pendingCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_PIPELINE_CLEANUP);
        long now = System.currentTimeMillis();
        PipelineCleanupRecord newRecord =
                new PipelineCleanupRecord(
                        pipelineLocation,
                        pipelineStatus,
                        savepointEnd,
                        taskGroups,
                        Collections.emptySet(),
                        false,
                        now,
                        0,
                        0);

        while (true) {
            PipelineCleanupRecord existing = pendingCleanupIMap.get(pipelineLocation);
            if (existing == null) {
                PipelineCleanupRecord prev =
                        pendingCleanupIMap.putIfAbsent(pipelineLocation, newRecord);
                if (prev == null) {
                    return;
                }
                existing = prev;
            }
            PipelineCleanupRecord merged = existing.mergeFrom(newRecord);
            if (merged.equals(existing)) {
                return;
            }
            if (pendingCleanupIMap.replace(pipelineLocation, existing, merged)) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    public void removeMetricsContext(
            PipelineLocation pipelineLocation, PipelineStatus pipelineStatus) {
        if (pipelineStatus.equals(PipelineStatus.FAILED)
                || (pipelineStatus.equals(PipelineStatus.FINISHED)
                        && !checkpointManager.isPipelineSavePointEnd(pipelineLocation))
                || pipelineStatus.equals(PipelineStatus.CANCELED)) {

            removePipelineMetrics(pipelineLocation);
        }
    }

    /**
     * Clears runtime metrics from a failed pipeline attempt before it is restored.
     *
     * <p>Task locations are stable across retries, so keeping the old snapshots would make the
     * replacement attempt continue counting from the failed attempt's values.
     *
     * <p>The failed attempt's task-group contexts are cleaned first: a context that survives the
     * wipe can re-populate the metrics store afterwards, defeating the reset. The reset is best
     * effort: a worker report that was collected before its context was cleaned can still land
     * right after the wipe, so at most such a millisecond-scale window can carry stale values.
     *
     * @param pipelineLocation pipeline that is about to be restored
     */
    public void clearPipelineMetricsForRestore(PipelineLocation pipelineLocation) {
        try {
            cleanTaskGroupContext(pipelineLocation);
        } catch (Exception e) {
            LOGGER.warning(
                    "Failed to clean task-group contexts before restoring " + pipelineLocation, e);
        }
        removePipelineMetrics(pipelineLocation);
    }

    /**
     * Removes the pipeline's metrics from the metrics store. Best effort: a failure is logged and
     * never propagated, so neither the terminal cleanup nor a pipeline restore is blocked.
     */
    private void removePipelineMetrics(PipelineLocation pipelineLocation) {
        try {
            seaTunnelServer.removeMetrics(pipelineLocation);
        } catch (Exception e) {
            LOGGER.severe(
                    String.format("failed to remove metrics for pipeline %s", pipelineLocation), e);
        }
    }

    private void cleanTaskGroupContext(PipelineLocation pipelineLocation) {
        Map<TaskGroupLocation, SlotProfile> slotProfileMap =
                ownedSlotProfilesIMap.get(pipelineLocation);
        if (slotProfileMap == null) {
            return;
        }
        slotProfileMap.forEach(
                (taskGroupLocation, slotProfile) -> {
                    try {
                        if (nodeEngine.getClusterService().getMember(slotProfile.getWorker())
                                != null) {
                            NodeEngineUtil.sendOperationToMemberNode(
                                            nodeEngine,
                                            new CleanTaskGroupContextOperation(taskGroupLocation),
                                            slotProfile.getWorker())
                                    .get();
                        }
                    } catch (Exception e) {
                        // Best effort per task group: one unreachable worker must not stop the
                        // remaining contexts from being cleaned, or those contexts would
                        // re-publish the failed attempt's metrics after the store was cleared.
                        if (e instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                        }
                        LOGGER.warning(
                                String.format(
                                        "%s clean TaskGroupContext with exception: %s.",
                                        taskGroupLocation, ExceptionUtils.getMessage(e)));
                    }
                });
    }

    public PhysicalPlan getPhysicalPlan() {
        return physicalPlan;
    }

    public void updateTaskExecutionState(TaskExecutionState taskExecutionState) {
        this.physicalPlan
                .getPipelineList()
                .forEach(
                        pipeline -> {
                            if (pipeline.getPipelineLocation().getPipelineId()
                                    != taskExecutionState.getTaskGroupLocation().getPipelineId()) {
                                return;
                            }

                            pipeline.getCoordinatorVertexList()
                                    .forEach(
                                            task -> {
                                                if (!task.getTaskGroupLocation()
                                                        .equals(
                                                                taskExecutionState
                                                                        .getTaskGroupLocation())) {
                                                    return;
                                                }

                                                task.updateStateByExecutionService(
                                                        taskExecutionState);
                                            });

                            pipeline.getPhysicalVertexList()
                                    .forEach(
                                            task -> {
                                                if (!task.getTaskGroupLocation()
                                                        .equals(
                                                                taskExecutionState
                                                                        .getTaskGroupLocation())) {
                                                    return;
                                                }

                                                task.updateStateByExecutionService(
                                                        taskExecutionState);
                                                if (taskExecutionState
                                                        .getExecutionState()
                                                        .isEndState()) {
                                                    releaseTaskGroupResource(
                                                            pipeline.getPipelineLocation(),
                                                            task.getTaskGroupLocation());
                                                }
                                            });
                        });
    }

    /** Execute savePoint, which will cause the job to end. */
    public CompletableFuture<Boolean> savePoint() {
        LOGGER.info(
                String.format(
                        "Begin do save point for Job %s (%s) ",
                        jobImmutableInformation.getJobConfig().getName(),
                        jobImmutableInformation.getJobId()));
        return CompletableFuture.supplyAsync(
                () -> {
                    boolean savepointCompleted = false;
                    SavepointCompletionResult savepointCompletionResult = null;
                    try {
                        physicalPlan.savepointJob();
                        PassiveCompletableFuture<CheckpointCoordinatorState>[]
                                passiveCompletableFutures =
                                        checkpointManager.triggerSavePointsAndWaitComplete();
                        savepointCompletionResult =
                                waitSavepointCompleted(passiveCompletableFutures);
                        savepointCompleted = savepointCompletionResult.isCompleted();
                        Optional<Exception> failureException =
                                getSavepointFailureException(savepointCompletionResult);
                        if (failureException.isPresent()) {
                            throw new SeaTunnelEngineException(failureException.get());
                        }
                        return savepointCompleted;
                    } finally {
                        if (!savepointCompleted) {
                            if (isSavepointStartPreconditionFailure(savepointCompletionResult)) {
                                LOGGER.info(
                                        String.format(
                                                "Savepoint for Job %s (%s) could not start because the checkpoint coordinator is not ready; restore job status to RUNNING for retry.",
                                                jobImmutableInformation.getJobConfig().getName(),
                                                jobImmutableInformation.getJobId()));
                                restoreRunningAfterSavepointStartFailure();
                            } else {
                                // At least one pipeline failed its final checkpoint. Some other
                                // pipelines may already have completed the savepoint and stopped,
                                // so the job must leave DOING_SAVEPOINT through a deterministic
                                // stop path instead of being reported as RUNNING.
                                physicalPlan.savepointFailed();
                            }
                        }
                    }
                });
    }

    private Optional<Exception> getSavepointFailureException(
            SavepointCompletionResult savepointCompletionResult) {
        Optional<Exception> nonPreconditionFailure =
                savepointCompletionResult.getExceptions().stream()
                        .filter(exception -> !isSavepointStartPreconditionException(exception))
                        .findFirst();
        return nonPreconditionFailure.isPresent()
                ? nonPreconditionFailure
                : savepointCompletionResult.getFirstException();
    }

    private void restoreRunningAfterSavepointStartFailure() {
        if (physicalPlan.getJobStatus() == JobStatus.DOING_SAVEPOINT) {
            physicalPlan.updateJobState(JobStatus.RUNNING);
        }
    }

    /**
     * Waits for every pipeline savepoint future and preserves all failures for the job-level
     * decision.
     *
     * <p>A stop-with-savepoint request fans out to independent checkpoint coordinators. The cleanup
     * decision must therefore be based on the whole result set, not on whichever pipeline fails
     * first or appears first in the pipeline list.
     */
    private SavepointCompletionResult waitSavepointCompleted(
            PassiveCompletableFuture<CheckpointCoordinatorState>[] passiveCompletableFutures) {
        try {
            CompletableFuture.allOf(passiveCompletableFutures).join();
        } catch (Exception e) {
            // Inspect every pipeline future below so a fast failure does not short-circuit the
            // stop-with-savepoint decision while another pipeline is still completing.
            LOGGER.fine(
                    "Savepoint aggregate future completed exceptionally; inspect every pipeline future before deciding stop-with-savepoint result",
                    e);
        }

        boolean savepointCompleted = true;
        boolean anyPipelineSuspended = false;
        List<Exception> exceptions = new ArrayList<>();
        for (PassiveCompletableFuture<CheckpointCoordinatorState> future :
                passiveCompletableFutures) {
            try {
                CheckpointCoordinatorState state = future.get();
                if (state == null
                        || state.getCheckpointCoordinatorStatus()
                                != CheckpointCoordinatorStatus.SUSPEND) {
                    savepointCompleted = false;
                } else {
                    anyPipelineSuspended = true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                savepointCompleted = false;
                exceptions.add(e);
            } catch (Exception e) {
                savepointCompleted = false;
                exceptions.add(e);
            }
        }
        return new SavepointCompletionResult(savepointCompleted, exceptions, anyPipelineSuspended);
    }

    /**
     * Returns true only when the savepoint failed before any pipeline could start a checkpoint.
     *
     * <p>These pre-start failures are safe to retry: no pipeline has reached {@link
     * CheckpointCoordinatorStatus#SUSPEND}, and every reported failure reason comes from a
     * checkpoint coordinator that rejected the request before creating a pending checkpoint. Any
     * genuine checkpoint failure, partial suspension, or non-exceptional non-suspend state must use
     * the deterministic stop fallback instead.
     */
    private boolean isSavepointStartPreconditionFailure(
            SavepointCompletionResult savepointCompletionResult) {
        if (savepointCompletionResult == null
                || savepointCompletionResult.isAnyPipelineSuspended()
                || savepointCompletionResult.getExceptions().isEmpty()) {
            return false;
        }

        return savepointCompletionResult.getExceptions().stream()
                .allMatch(this::isSavepointStartPreconditionException);
    }

    /**
     * Returns true for checkpoint coordinator failures that happen before a savepoint checkpoint is
     * created.
     */
    private boolean isSavepointStartPreconditionException(Exception exception) {
        Throwable rootException = ExceptionUtils.getRootException(exception);
        if (!(rootException instanceof CheckpointException)) {
            return false;
        }

        CheckpointCloseReason failureReason =
                ((CheckpointException) rootException).getCheckpointFailureReason();
        return failureReason == CheckpointCloseReason.TASK_NOT_ALL_READY_WHEN_SAVEPOINT
                || failureReason == CheckpointCloseReason.CHECKPOINT_COORDINATOR_SHUTDOWN;
    }

    /**
     * Aggregated outcome of all pipeline savepoint futures.
     *
     * <p>The job can be restored to RUNNING only when all failures are retryable pre-start
     * rejections. A single genuine checkpoint failure or already-suspended pipeline means some
     * pipeline state may have changed, so the job must use the stop fallback.
     */
    private static class SavepointCompletionResult {

        private final boolean completed;
        private final List<Exception> exceptions;
        private final boolean anyPipelineSuspended;

        private SavepointCompletionResult(
                boolean completed, List<Exception> exceptions, boolean anyPipelineSuspended) {
            this.completed = completed;
            this.exceptions = exceptions;
            this.anyPipelineSuspended = anyPipelineSuspended;
        }

        private boolean isCompleted() {
            return completed;
        }

        private Optional<Exception> getFirstException() {
            return exceptions.stream().findFirst();
        }

        private List<Exception> getExceptions() {
            return exceptions;
        }

        private boolean isAnyPipelineSuspended() {
            return anyPipelineSuspended;
        }
    }

    public void setOwnedSlotProfiles(
            @NonNull PipelineLocation pipelineLocation,
            @NonNull Map<TaskGroupLocation, SlotProfile> pipelineOwnedSlotProfiles) {
        ownedSlotProfilesIMap.put(pipelineLocation, pipelineOwnedSlotProfiles);
        try {
            RetryUtils.retryWithException(
                    () ->
                            pipelineOwnedSlotProfiles.equals(
                                    ownedSlotProfilesIMap.get(pipelineLocation)),
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            exception -> exception instanceof NullPointerException && isRunning,
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception e) {
            throw new SeaTunnelEngineException(
                    "Can not sync pipeline owned slot profiles with IMap", e);
        }
    }

    public SlotProfile getOwnedSlotProfiles(@NonNull TaskGroupLocation taskGroupLocation) {
        Map<TaskGroupLocation, SlotProfile> taskGroupLocationSlotProfileMap =
                ownedSlotProfilesIMap.get(
                        new PipelineLocation(
                                taskGroupLocation.getJobId(), taskGroupLocation.getPipelineId()));
        if (taskGroupLocationSlotProfileMap == null) {
            return null;
        }

        return taskGroupLocationSlotProfileMap.get(taskGroupLocation);
    }

    public ExecutorService getExecutorService() {
        return executorService;
    }

    public void interrupt() {
        isRunning = false;
        jobMasterCompleteFuture.completeExceptionally(new InterruptedException());
    }

    public void neverNeedRestore() {
        this.needRestore = false;
    }

    public EngineConfig getEngineConfig() {
        return this.engineConfig;
    }

    public CoordinatorService getCoordinatorService() {
        return this.seaTunnelServer.getCoordinatorService();
    }

    @VisibleForTesting
    public IMap<Object, Object> getRunningJobStateIMap() {
        return runningJobStateIMap;
    }
}
