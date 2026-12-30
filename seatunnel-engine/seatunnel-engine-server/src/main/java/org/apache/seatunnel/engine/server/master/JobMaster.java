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
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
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
import org.apache.seatunnel.engine.server.metrics.archive.MetricsArchiveCoordinator;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineHistoryRecord;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveRecord;
import org.apache.seatunnel.engine.server.metrics.archive.SavepointBaselineEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.TaskStatusAckResponse;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSummary;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupMetricsOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.Getter;
import lombok.NonNull;

import java.net.URL;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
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

    private final FlakeIdGenerator flakeIdGenerator;

    private final ResourceManager resourceManager;

    private final JobHistoryService jobHistoryService;

    /** The scheduler may reserve the same job again after preparation or a termination request. */
    private volatile boolean pendingMetricsPrepared;

    /** A takeover can see a deployment authorization before the previous master's Group write. */
    private volatile boolean executionIdentityPending;

    private CheckpointManager checkpointManager;

    private CompletableFuture<JobResult> jobMasterCompleteFuture;

    private JobImmutableInformation jobImmutableInformation;

    private long initializationTimestamp;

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

    @Getter private volatile String jobRunId;

    public String getErrorMessage() {
        return errorMessage;
    }

    private String errorMessage;

    public JobMaster(
            @NonNull Long jobId,
            @NonNull Data jobImmutableInformationData,
            @NonNull NodeEngine nodeEngine,
            @NonNull ExecutorService executorService,
            @NonNull ResourceManager resourceManager,
            @NonNull JobHistoryService jobHistoryService,
            @NonNull IMap runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsIMap,
            @NonNull IMap ownedSlotProfilesIMap,
            @NonNull IMap<Long, JobInfo> runningJobInfoIMap,
            EngineConfig engineConfig,
            SeaTunnelServer seaTunnelServer) {
        this(
                jobId,
                null,
                jobImmutableInformationData,
                nodeEngine,
                executorService,
                resourceManager,
                jobHistoryService,
                runningJobStateIMap,
                runningJobStateTimestampsIMap,
                ownedSlotProfilesIMap,
                runningJobInfoIMap,
                engineConfig,
                seaTunnelServer);
    }

    /**
     * Creates a job master bound to a unique run identifier.
     *
     * @param jobId job identifier
     * @param jobRunId unique run identifier isolating runs that reuse {@code jobId}
     * @param jobImmutableInformationData serialized immutable job information
     * @param nodeEngine Hazelcast node engine
     * @param executorService job executor service
     * @param resourceManager cluster resource manager
     * @param jobHistoryService finished job history service
     * @param runningJobStateIMap running job state map
     * @param runningJobStateTimestampsIMap running job state timestamp map
     * @param ownedSlotProfilesIMap owned slot profiles map
     * @param runningJobInfoIMap running job info map
     * @param engineConfig engine configuration
     * @param seaTunnelServer SeaTunnel server instance
     */
    public JobMaster(
            @NonNull Long jobId,
            String jobRunId,
            @NonNull Data jobImmutableInformationData,
            @NonNull NodeEngine nodeEngine,
            @NonNull ExecutorService executorService,
            @NonNull ResourceManager resourceManager,
            @NonNull JobHistoryService jobHistoryService,
            @NonNull IMap runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsIMap,
            @NonNull IMap ownedSlotProfilesIMap,
            @NonNull IMap<Long, JobInfo> runningJobInfoIMap,
            EngineConfig engineConfig,
            SeaTunnelServer seaTunnelServer) {
        this.jobId = jobId;
        this.jobRunId = jobRunId;
        this.jobImmutableInformationData = jobImmutableInformationData;
        this.nodeEngine = nodeEngine;
        this.executorService = executorService;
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
            if (restart) {
                executionIdentityPending = !restoreVerticesExecutionIdentity();
            }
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

    /** Existing callers that own the current slot may release it by location. */
    public void releaseTaskGroupResource(
            PipelineLocation pipelineLocation, TaskGroupLocation location) {
        releaseTaskGroupResource(pipelineLocation, location, getOwnedSlotProfiles(location));
    }

    /**
     * Release the accepted attempt's original allocation. Worker checks its sequence atomically.
     */
    public void releaseTaskGroupResource(
            PipelineLocation pipelineLocation,
            TaskGroupLocation taskGroupLocation,
            SlotProfile taskGroupSlotProfile) {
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
        jobHistoryService.storeJobInfo(jobImmutableInformation.getJobId(), getJobDAGInfo());
        jobHistoryService.storeFinishedJobState(this);
        boolean terminalRecorded = finalizeRunMetricsArchive();
        // The job cannot allocate again, so drop its job-scoped allocation bookkeeping.
        resourceManager.resetSlotAllocationState(jobImmutableInformation.getJobId());
        boolean checkpointDisposalRecorded =
                checkpointManager.clearCheckpointOrRecordDisposal(physicalPlan.getJobStatus());
        if ((!terminalRecorded || !checkpointDisposalRecorded)
                && seaTunnelServer.getCoordinatorService() != null) {
            seaTunnelServer
                    .getCoordinatorService()
                    .retryTerminalJobCleanup(jobId, jobRunId, initializationTimestamp);
            return;
        }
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

    /**
     * Returns the owning {@link SeaTunnelServer} instance for internal coordinator/archive hooks.
     *
     * @return owning SeaTunnel server, or {@code null} in isolated tests
     */
    public SeaTunnelServer getSeaTunnelServer() {
        return seaTunnelServer;
    }

    public CheckpointManager getCheckpointManager() {
        return checkpointManager;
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
        return getCurrJobMetrics(taskGroupLocationSlotProfileMap);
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
        return collectJobMetrics(taskGroupLocationSlotProfileMap, jobRunId);
    }

    public List<RawJobMetrics> getCurrJobMetrics(
            Map<TaskGroupLocation, Address> taskGroupLocationSlotProfileMap) {
        return collectJobMetrics(taskGroupLocationSlotProfileMap, null);
    }

    private List<RawJobMetrics> collectJobMetrics(
            Map<TaskGroupLocation, Address> taskGroupLocationSlotProfileMap, String expectedRun) {
        Map<Address, List<TaskGroupLocation>> taskGroupLocationMap = new HashMap<>();

        for (Map.Entry<TaskGroupLocation, Address> entry :
                taskGroupLocationSlotProfileMap.entrySet()) {
            taskGroupLocationMap
                    .computeIfAbsent(entry.getValue(), k -> new ArrayList<>())
                    .add(entry.getKey());
        }
        List<RawJobMetrics> metrics = new ArrayList<>();
        Map<TaskGroupLocation, TerminalMetricsSummary> observations = new HashMap<>();
        taskGroupLocationMap.forEach(
                (address, taskGroupLocations) -> {
                    try {
                        if (nodeEngine.getClusterService().getMember(address) != null) {
                            Object response =
                                    NodeEngineUtil.sendOperationToMemberNode(
                                                    nodeEngine,
                                                    new GetTaskGroupMetricsOperation(
                                                            taskGroupLocations, expectedRun),
                                                    address)
                                            .get();
                            if (response instanceof RawJobMetrics) {
                                metrics.add((RawJobMetrics) response);
                            } else if (response instanceof Map && expectedRun != null) {
                                ((Map<?, ?>) response)
                                        .forEach(
                                                (location, summary) ->
                                                        observations.put(
                                                                (TaskGroupLocation) location,
                                                                (TerminalMetricsSummary) summary));
                            }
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
        if (!observations.isEmpty()) {
            MetricsArchiveCoordinator archive = resolveMetricsArchiveCoordinator();
            if (archive != null) {
                metrics.addAll(archive.recordEndObservations(expectedRun, observations));
            }
        }
        return metrics;
    }

    public void savePipelineMetricsToHistory(PipelineLocation pipelineLocation) {
        List<RawJobMetrics> currJobMetrics =
                this.getCurrJobMetrics(Collections.singletonList(pipelineLocation));
        JobMetrics jobMetrics = JobMetricsUtil.toJobMetrics(currJobMetrics);
        markPipelineSavepointIfNeeded(pipelineLocation);
        PipelineHistoryRecord archived = archivePipelineMetricsForRun(pipelineLocation);
        JobMetrics archivedJobMetrics = MetricsArchiveCoordinator.toJobMetrics(archived);
        JobMetrics effectiveMetrics =
                archivedJobMetrics != null
                        ? MetricsArchiveCoordinator.projectHistory(
                                jobMetrics,
                                archivedJobMetrics,
                                Collections.singletonMap(
                                        String.valueOf(pipelineLocation.getPipelineId()),
                                        archived.getQuality()))
                        : jobMetrics;
        long currentJobId = this.getJobImmutableInformation().getJobId();
        synchronized (metricsLock) {
            jobHistoryService.storeRunMetricsIfLatest(
                    currentJobId, jobRunId, initializationTimestamp, effectiveMetrics, false);
        }
        // Clean TaskGroupContext for TaskExecutionServer only when archive is complete or disabled
        if (archived != null || resolveMetricsArchiveCoordinator() == null) {
            this.cleanTaskGroupContext(pipelineLocation);
        }
    }

    /**
     * Ensures the run archive manifest exists in distributed storage before authorizing vertex
     * dispatch, allowing safe reconciliation if submission raced with master failover.
     */
    public void ensureRunArchiveManifestRegistered() {
        MetricsArchiveCoordinator archiveCoordinator = resolveMetricsArchiveCoordinator();
        if (archiveCoordinator == null || jobRunId == null || physicalPlan == null) {
            return;
        }
        List<Integer> expectedPipelineIds =
                physicalPlan.getPipelineList().stream()
                        .map(p -> p.getPipelineLocation().getPipelineId())
                        .collect(Collectors.toList());
        archiveCoordinator.registerRun(jobRunId, jobId, expectedPipelineIds, 1L, null);
    }

    private MetricsArchiveCoordinator resolveMetricsArchiveCoordinator() {
        if (seaTunnelServer == null || seaTunnelServer.getCoordinatorService() == null) {
            return null;
        }
        return seaTunnelServer.getCoordinatorService().getMetricsArchiveCoordinator();
    }

    /** Visit every vertex so cancellation can still reach the surviving attempts. */
    private boolean restoreVerticesExecutionIdentity() {
        if (physicalPlan == null || jobRunId == null) {
            return true;
        }
        boolean ready = true;
        for (SubPlan subPlan : physicalPlan.getPipelineList()) {
            for (PhysicalVertex coordinator : subPlan.getCoordinatorVertexList()) {
                ready &= coordinator.restoreExecutionIdentityFromArchive();
            }
            for (PhysicalVertex vertex : subPlan.getPhysicalVertexList()) {
                ready &= vertex.restoreExecutionIdentityFromArchive();
            }
        }
        return ready;
    }

    /** Keep the scheduler's fast path local. Remote reads run on the preparation executor. */
    public boolean needsPendingMetricsPreparation() {
        return !pendingMetricsPrepared
                && (executionIdentityPending || jobImmutableInformation.isStartWithSavePoint());
    }

    /** Return false to retry before reserving slots, without spending a deployment retry. */
    public boolean preparePendingMetrics() {
        if (executionIdentityPending) {
            boolean ready = restoreVerticesExecutionIdentity();
            JobStatus status = physicalPlan.getJobStatus();
            if (status == JobStatus.CANCELING
                    || status == JobStatus.FAILING
                    || (status != null && status.isEndState())) {
                // Allow the existing termination path to proceed even on a savepoint restore.
                pendingMetricsPrepared = true;
                return true;
            }
            if (!ready) {
                return false;
            }
            executionIdentityPending = false;
        }
        if (jobImmutableInformation.isStartWithSavePoint()) {
            claimAndAttachSavepointBaselines();
        }
        pendingMetricsPrepared = true;
        return true;
    }

    private void claimAndAttachSavepointBaselines() {
        MetricsArchiveCoordinator archiveCoordinator = resolveMetricsArchiveCoordinator();
        if (archiveCoordinator == null
                || checkpointManager == null
                || physicalPlan == null
                || jobRunId == null) {
            return;
        }
        long now = System.currentTimeMillis();
        for (SubPlan subPlan : physicalPlan.getPipelineList()) {
            RunArchiveRecord current = archiveCoordinator.getRunArchive(jobRunId);
            if (current != null && current.isDispatchClosed()) {
                return;
            }
            int pipelineId = subPlan.getPipelineLocation().getPipelineId();
            String restoredSavepointId =
                    checkpointManager.getRestoredPipelineSavepointId(pipelineId);
            if (restoredSavepointId == null) {
                continue;
            }
            try {
                MetricsArchiveCoordinator.SavepointClaimResult claim =
                        archiveCoordinator.claimSavepointBaseline(
                                jobId, restoredSavepointId, pipelineId, jobRunId, now);
                if (claim.getOutcome() == SavepointBaselineEntryProcessor.Outcome.ABSENT
                        && archiveCoordinator.isSavepointBaselinePending(
                                jobId, pipelineId, restoredSavepointId)) {
                    throw new IllegalStateException(
                            "Source savepoint metrics are still being archived");
                }
                if (claim.getOutcome() == SavepointBaselineEntryProcessor.Outcome.ABSENT) {
                    // The source may have completed between the first claim and the Work lookup.
                    claim =
                            archiveCoordinator.claimSavepointBaseline(
                                    jobId, restoredSavepointId, pipelineId, jobRunId, now);
                }
                if (claim.getRecord() != null) {
                    Set<TaskGroupLocation> expectedGroups = collectExpectedGroups(subPlan);
                    archiveCoordinator.attachInheritedSavepointBaseline(
                            jobRunId, jobId, pipelineId, 1L, expectedGroups, claim.getRecord());
                }
            } catch (Exception e) {
                LOGGER.warning(
                        String.format(
                                "Failed to claim savepoint baseline for jobId=%s, pipelineId=%d, savepointId=%s: %s",
                                jobId,
                                pipelineId,
                                restoredSavepointId,
                                ExceptionUtils.getMessage(e)));
                throw new SeaTunnelEngineException(
                        "Could not restore savepoint metrics for job " + jobId, e);
            }
        }
    }

    private Set<TaskGroupLocation> collectExpectedGroups(SubPlan subPlan) {
        Set<TaskGroupLocation> groups = new LinkedHashSet<>();
        for (PhysicalVertex coordinator : subPlan.getCoordinatorVertexList()) {
            groups.add(coordinator.getTaskGroupLocation());
        }
        for (PhysicalVertex vertex : subPlan.getPhysicalVertexList()) {
            groups.add(vertex.getTaskGroupLocation());
        }
        return groups;
    }

    private void markPipelineSavepointIfNeeded(PipelineLocation pipelineLocation) {
        MetricsArchiveCoordinator archiveCoordinator = resolveMetricsArchiveCoordinator();
        if (archiveCoordinator == null
                || jobRunId == null
                || pipelineLocation == null
                || checkpointManager == null
                || !checkpointManager.isPipelineSavePointEnd(pipelineLocation)) {
            return;
        }
        int pipelineId = pipelineLocation.getPipelineId();
        String savepointId = checkpointManager.getPipelineSavepointId(pipelineId);
        if (savepointId != null) {
            archiveCoordinator.markPipelineSavepointRequired(
                    jobRunId,
                    pipelineId,
                    savepointId,
                    checkpointManager.getCheckpointMetadataAuthority());
        }
    }

    private PipelineHistoryRecord archivePipelineMetricsForRun(PipelineLocation pipelineLocation) {
        MetricsArchiveCoordinator archiveCoordinator = resolveMetricsArchiveCoordinator();
        if (jobRunId == null || pipelineLocation == null || archiveCoordinator == null) {
            return null;
        }
        try {
            Object rawStatus = runningJobStateIMap.get(pipelineLocation);
            String statusName =
                    rawStatus != null ? rawStatus.toString() : PipelineStatus.FINISHED.name();
            return archiveCoordinator.archivePipeline(
                    jobRunId,
                    pipelineLocation.getPipelineId(),
                    statusName,
                    System.currentTimeMillis());
        } catch (Exception e) {
            LOGGER.warning(
                    String.format(
                            "Failed to archive pipeline metrics for runId=%s, pipeline=%s: %s",
                            jobRunId, pipelineLocation, ExceptionUtils.getMessage(e)));
            return null;
        }
    }

    private boolean finalizeRunMetricsArchive() {
        MetricsArchiveCoordinator archiveCoordinator = resolveMetricsArchiveCoordinator();
        if (jobRunId == null || archiveCoordinator == null) {
            return jobRunId == null;
        }
        boolean recorded = false;
        try {
            long now = System.currentTimeMillis();
            JobStatus status =
                    physicalPlan != null && physicalPlan.getJobStatus() != null
                            ? physicalPlan.getJobStatus()
                            : JobStatus.FINISHED;
            long retentionMs =
                    Math.max(
                            engineConfig != null
                                    ? TimeUnit.MINUTES.toMillis(
                                            engineConfig.getHistoryJobExpireMinutes())
                                    : TimeUnit.MINUTES.toMillis(30),
                            TimeUnit.MINUTES.toMillis(30));
            String runSavepointId = null;
            if (physicalPlan != null && checkpointManager != null) {
                for (SubPlan subPlan : physicalPlan.getPipelineList()) {
                    PipelineLocation pipelineLocation = subPlan.getPipelineLocation();
                    if (checkpointManager.isPipelineSavePointEnd(pipelineLocation)) {
                        int pid = pipelineLocation.getPipelineId();
                        String spId = checkpointManager.getPipelineSavepointId(pid);
                        if (spId != null) {
                            if (runSavepointId == null) {
                                runSavepointId = spId;
                            }
                            archiveCoordinator.markPipelineSavepointRequired(
                                    jobRunId,
                                    pid,
                                    spId,
                                    checkpointManager.getCheckpointMetadataAuthority());
                        }
                    }
                }
            }
            RunArchiveEntryProcessor.Outcome outcome =
                    archiveCoordinator.markJobTerminal(
                            jobRunId,
                            status.name(),
                            now,
                            TimeUnit.SECONDS.toMillis(60),
                            TimeUnit.MINUTES.toMillis(10),
                            retentionMs,
                            runSavepointId);
            recorded =
                    outcome == RunArchiveEntryProcessor.Outcome.APPLIED
                            || outcome == RunArchiveEntryProcessor.Outcome.ALREADY_APPLIED
                            || outcome == RunArchiveEntryProcessor.Outcome.EXPIRED;
            if (!recorded) {
                return false;
            }
            if (physicalPlan != null) {
                for (SubPlan subPlan : physicalPlan.getPipelineList()) {
                    archiveCoordinator.archivePipeline(
                            jobRunId,
                            subPlan.getPipelineLocation().getPipelineId(),
                            status.name(),
                            now);
                }
            }
            RunArchiveRecord committed = archiveCoordinator.tryPublishJobCommit(jobRunId, now);
            seaTunnelServer.getCoordinatorService().syncCommittedRunToJobHistory(committed);
        } catch (Exception e) {
            LOGGER.warning(
                    String.format(
                            "Failed to finalize job metrics archive for runId=%s, jobId=%s: %s",
                            jobRunId, jobId, ExceptionUtils.getMessage(e)));
        }
        // Once marked terminal the archive sweep owns retries. Until then preserve JobInfo.
        return recorded;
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

            // The archive sweep owns scoped snapshots. A legacy cleanup may overlap a new run.
            CoordinatorService coordinator = seaTunnelServer.getCoordinatorService();
            if (coordinator != null) {
                coordinator.cleanupPipelineMetrics(pipelineLocation, null);
            }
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
        applyTaskExecutionState(taskExecutionState);
    }

    /**
     * Applies a terminal task execution state notification to the matching vertex and releases
     * task-group resources only when the notification transitions the active attempt.
     *
     * @param taskExecutionState terminal execution state reported by worker
     * @return explicit state-channel acknowledgement
     */
    public TaskStatusAckResponse.StateAck applyTaskExecutionState(
            TaskExecutionState taskExecutionState) {
        String activeRunId = this.jobRunId;
        if (activeRunId != null
                && taskExecutionState.getJobRunId() != null
                && !activeRunId.equals(taskExecutionState.getJobRunId())) {
            LOGGER.info(
                    String.format(
                            "Ignore stale task status for job %s from runId %s (active runId=%s)",
                            jobId, taskExecutionState.getJobRunId(), activeRunId));
            return TaskStatusAckResponse.StateAck.STALE_EXECUTION;
        }
        if (this.physicalPlan == null) {
            return TaskStatusAckResponse.StateAck.RETRY_LATER;
        }
        TaskGroupLocation targetLocation = taskExecutionState.getTaskGroupLocation();
        for (SubPlan pipeline : this.physicalPlan.getPipelineList()) {
            if (pipeline.getPipelineLocation().getPipelineId() != targetLocation.getPipelineId()) {
                continue;
            }
            for (PhysicalVertex task : pipeline.getCoordinatorVertexList()) {
                if (task.getTaskGroupLocation().equals(targetLocation)) {
                    return task.applyTerminalStateFromExecutionService(taskExecutionState);
                }
            }
            for (PhysicalVertex task : pipeline.getPhysicalVertexList()) {
                if (task.getTaskGroupLocation().equals(targetLocation)) {
                    // The transition may synchronously wake a replacement. Never re-read its slot.
                    SlotProfile allocation = getOwnedSlotProfiles(targetLocation);
                    TaskStatusAckResponse.StateAck ack =
                            task.applyTerminalStateFromExecutionService(taskExecutionState);
                    if (ack == TaskStatusAckResponse.StateAck.APPLIED
                            && taskExecutionState.getExecutionState().isEndState()) {
                        releaseTaskGroupResource(
                                pipeline.getPipelineLocation(),
                                task.getTaskGroupLocation(),
                                allocation);
                    }
                    return ack;
                }
            }
        }
        return TaskStatusAckResponse.StateAck.STALE_EXECUTION;
    }

    /**
     * Updates the job run identifier (used by tests or restore flows before plan execution).
     *
     * @param jobRunId unique run identifier
     */
    public void setJobRunId(String jobRunId) {
        this.jobRunId = jobRunId;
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
