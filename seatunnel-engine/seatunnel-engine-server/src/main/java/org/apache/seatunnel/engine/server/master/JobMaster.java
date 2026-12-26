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
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.hazelcast.jet.impl.util.ExceptionUtil.withTryCatch;
import static org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode.HANDLE_SAVE_MODE_FAILED;
import static org.apache.seatunnel.common.constants.JobMode.BATCH;

public class JobMaster {
    private static final ILogger LOGGER = Logger.getLogger(JobMaster.class);

    /**
     * Upper bound for one aggregate slot grant to return. Bounded completion keeps a stalled
     * allocation from blocking the admission thread or the single matcher thread forever; an
     * abandoned grant is released when its request eventually completes.
     */
    static final long GRANT_COMPLETION_TIMEOUT_SECONDS = 30;

    private final Object metricsLock = new Object();

    private PhysicalPlan physicalPlan;

    private final Data jobImmutableInformationData;

    private final NodeEngine nodeEngine;

    private final ExecutorService executorService;

    private final FlakeIdGenerator flakeIdGenerator;

    private final ResourceManager resourceManager;

    private final JobHistoryService jobHistoryService;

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

    private volatile boolean isRunning = true;

    // Serialize publication with the terminal snapshot without making cancellation wait
    // for a running allocation RPC. Never join a release while holding this lock.
    private final Object grantPublicationLock = new Object();

    // An accepted deployment can still be discarded by shutdownNow. Until it starts, the
    // JobMaster owns these exact futures and can return their slots on coordinator teardown.
    private final Map<PipelineLocation, Map<TaskGroupLocation, CompletableFuture<SlotProfile>>>
            queuedDeployments = new HashMap<>();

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

    /**
     * Test gate run between the final interrupt/epoch checks and the publication fence, letting a
     * test drop a coordinator generation exactly into the publication window. Null outside tests.
     */
    volatile Runnable beforePublicationHook;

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
        // scoped per job (#13464), so this only drops the counters of the job being pre-applied.
        // Replacing a global map here used to wipe the in-flight counters of every other job, and
        // left the shared map null until some caller installed it — the fixed-slot declarative
        // path reaches the same strategies through
        // ResourceRequestHandler#preCheckWorkerResource -> selectWorker, which now creates the
        // job's map lazily, so the reset no longer gates allocation on an installed map.
        resourceManager.resetSlotAllocationState(jobImmutableInformation.getJobId());

        // Fixed-slot mode is declarative: no active slot request happens here. Pipelines are
        // covered by failover-reusable slots where possible, registered into the ResourceMatcher
        // otherwise, and the matcher grants slots on every worker-truth update.
        if (isFixedSlotMode()) {
            return preApplyResourcesFixedSlot(subPlan);
        }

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
     * Fixed-slot declarative pre-apply: cover task groups with failover-reusable slots where
     * possible and register the rest into the {@link ResourceMatcher}. No slot request is sent from
     * this method itself; grants happen through {@link #tryAllocateWaitingPipeline}.
     *
     * <p>Under the {@code REJECT} schedule strategy the legacy admission contract is preserved: a
     * job is only admitted when <b>every</b> pipeline is satisfied, and a partial result releases
     * the freshly granted slots again so the failed admission leaves no ownership behind. Under
     * {@code WAIT} the job may start with the pipelines that fit while the rest wait declaratively
     * — that partial admission is what keeps a job whose demand exceeds the cluster capacity from
     * staying PENDING forever.
     *
     * @return {@code true} when the caller may proceed — per-pipeline callers always can (the
     *     pipeline is either covered or registered and waiting); whole-job callers per the strategy
     *     contract above
     */
    private boolean preApplyResourcesFixedSlot(SubPlan subPlan) {
        List<SubPlan> pipelines =
                subPlan != null
                        ? Collections.singletonList(subPlan)
                        : physicalPlan.getPipelineList();
        boolean anySatisfied = false;
        boolean allSatisfied = true;
        int satisfiedPipelines = 0;
        // The classification is stable for the job's lifetime (it judges the plan's total
        // demand, not the grants this loop is about to make) and is read before the loop so the
        // whole attempt applies one consistent admission contract.
        boolean atomicAdmission =
                ScheduleStrategy.REJECT.equals(engineConfig.getScheduleStrategy())
                        || canBeAdmittedAtomically();
        // Slot grants made by this attempt, in futures order. Only needed to undo a rejected
        // whole-job admission; grants are published into the plan's futures map as they are made,
        // so a failed admission must not leave them behind.
        List<CompletableFuture<SlotProfile>> grantsOfThisAttempt = new ArrayList<>();
        long attemptBudgetNanos = TimeUnit.SECONDS.toNanos(GRANT_COMPLETION_TIMEOUT_SECONDS);
        for (SubPlan pipeline : pipelines) {
            // cover with failover-reusable slots first, then allocate what fits now; whatever
            // cannot be satisfied registers into the matcher and waits declaratively
            if (applyReusableSlots(pipeline)) {
                anySatisfied = true;
                satisfiedPipelines++;
            } else {
                // Task groups that already hold a reused (failover-takeover) assignment before
                // this attempt grants anything. Only futures outside this set were granted by
                // the attempt below, so a REJECT undo can never release a reused slot.
                Set<TaskGroupLocation> coveredBeforeGrant = coveredLocations(pipeline);
                long attemptStart = System.nanoTime();
                boolean granted = tryAllocateWaitingPipeline(pipeline);
                boolean attemptTimedOut = System.nanoTime() - attemptStart >= attemptBudgetNanos;
                if (granted) {
                    anySatisfied = true;
                    satisfiedPipelines++;
                    collectFreshGrants(pipeline, coveredBeforeGrant, grantsOfThisAttempt);
                } else {
                    allSatisfied = false;
                    getResourceMatcher().register(this, pipeline);
                    if (attemptTimedOut) {
                        // One stalled worker already consumed the whole grant budget on the
                        // single pending-job scheduler thread; paying it once per pipeline would
                        // stall every other job's admission. The remaining pipelines register
                        // through their own state process once this attempt returns.
                        LOGGER.warning(
                                String.format(
                                        "Fixed-slot pre-apply of job %s stopped after a slot"
                                                + " grant attempt timed out; the remaining"
                                                + " pipelines are evaluated separately",
                                        jobImmutableInformation.getJobId()));
                        break;
                    }
                }
            }
        }
        // A job that can fit in the cluster as a whole is never started with a partially
        // resourced plan: either every pipeline is granted or none is. That all-or-nothing
        // admission has always been the fixed-slot contract. Only a job whose demand can never be
        // satisfied at once — demand above the cluster's total slot capacity, the #13345 family —
        // may be admitted pipeline by pipeline; waiting for all of it would keep it PENDING
        // forever, which is the starvation this matcher exists to remove. REJECT keeps the
        // all-or-nothing contract unconditionally.
        if (atomicAdmission && !allSatisfied) {
            LOGGER.info(
                    String.format(
                            "Fixed-slot admission of job %s keeps the all-pipelines contract:"
                                    + " %d of %d pipelines fit, releasing the fresh grants",
                            jobImmutableInformation.getJobId(),
                            satisfiedPipelines,
                            pipelines.size()));
            undoFreshGrants(grantsOfThisAttempt);
            return false;
        }
        return anySatisfied;
    }

    /**
     * Collects the slots this attempt freshly granted for the pipeline. Futures that already
     * existed before the attempt (failover-reused assignments published by {@link
     * #applyReusableSlots}) are excluded: they are owned since before the failover and must not be
     * released by a failed admission.
     */
    private void collectFreshGrants(
            SubPlan pipeline,
            Set<TaskGroupLocation> coveredBeforeGrant,
            List<CompletableFuture<SlotProfile>> grantsOfThisAttempt) {
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures =
                physicalPlan.getPreApplyResourceFutures();
        Stream.concat(
                        pipeline.getCoordinatorVertexList().stream(),
                        pipeline.getPhysicalVertexList().stream())
                .map(PhysicalVertex::getTaskGroupLocation)
                .filter(location -> !coveredBeforeGrant.contains(location))
                .map(futures::get)
                .filter(future -> future != null && !future.isCompletedExceptionally())
                .forEach(grantsOfThisAttempt::add);
    }

    /** Task groups that already hold an unfailed pre-applied future. */
    private Set<TaskGroupLocation> coveredLocations(SubPlan pipeline) {
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures =
                physicalPlan.getPreApplyResourceFutures();
        return Stream.concat(
                        pipeline.getCoordinatorVertexList().stream(),
                        pipeline.getPhysicalVertexList().stream())
                .map(PhysicalVertex::getTaskGroupLocation)
                .filter(
                        location -> {
                            CompletableFuture<SlotProfile> future = futures.get(location);
                            return future != null && !future.isCompletedExceptionally();
                        })
                .collect(Collectors.toSet());
    }

    /** Releases fresh grants of a failed partial admission and drops their published futures. */
    private void undoFreshGrants(List<CompletableFuture<SlotProfile>> grantsOfThisAttempt) {
        List<SlotProfile> slots = new ArrayList<>();
        for (CompletableFuture<SlotProfile> future : grantsOfThisAttempt) {
            try {
                SlotProfile slot = future.join();
                if (slot != null) {
                    slots.add(slot);
                }
            } catch (Exception e) {
                // failed grants hold no slots
            }
        }
        if (!slots.isEmpty()) {
            try {
                resourceManager.releaseResources(jobImmutableInformation.getJobId(), slots).join();
            } catch (Exception e) {
                LOGGER.warning(
                        String.format(
                                "Releasing the fresh grants of the rejected admission of job %s"
                                        + " failed: %s",
                                jobImmutableInformation.getJobId(), ExceptionUtils.getMessage(e)));
            }
        }
        // A released slot must not stay published; the pipeline state process would redeploy onto
        // profiles the worker no longer owns. The job ends as failed here, but a restored attempt
        // must start from a clean coverage view.
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures =
                physicalPlan.getPreApplyResourceFutures();
        for (CompletableFuture<SlotProfile> future : grantsOfThisAttempt) {
            futures.values().removeIf(published -> published == future);
        }
    }

    /**
     * Covers the pipeline's task groups with failover-reusable slots (master switch restore).
     * Consuming a reusable slot is the first successful allocation after failover, so the
     * failover-restore flag is cleared here.
     *
     * @return {@code true} when every task group is covered by an unfailed pre-applied future
     */
    private boolean applyReusableSlots(SubPlan pipeline) {
        boolean allCovered = true;
        boolean reusableGranted = false;
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures =
                physicalPlan.getPreApplyResourceFutures();
        for (PhysicalVertex vertex :
                Stream.concat(
                                pipeline.getCoordinatorVertexList().stream(),
                                pipeline.getPhysicalVertexList().stream())
                        .filter(vertex -> taskGroupNeedsSlot(pipeline, vertex))
                        .collect(Collectors.toList())) {
            TaskGroupLocation location = vertex.getTaskGroupLocation();
            CompletableFuture<SlotProfile> existing = futures.get(location);
            if (existing != null && !existing.isCompletedExceptionally()) {
                continue;
            }
            SlotProfile reusableSlot = getReusableSlot(location);
            if (reusableSlot != null) {
                futures.put(location, CompletableFuture.completedFuture(reusableSlot));
                reusableGranted = true;
            } else {
                allCovered = false;
            }
        }
        if (reusableGranted) {
            masterFailoverRestore = false;
        }
        return allCovered;
    }

    /**
     * Fixed-slot wait entry called from the pipeline state process: covers reusable slots first,
     * registers the pipeline into the matcher for the rest, and reports whether the pipeline can
     * deploy right away.
     */
    public boolean prepareWaitingPipeline(SubPlan subPlan) {
        if (applyReusableSlots(subPlan)) {
            return true;
        }
        getResourceMatcher().register(this, subPlan);
        return false;
    }

    /**
     * Whether every task group that still needs a slot holds an unfailed pre-applied future.
     * Diagnostic/test helper only. Absent (waiting in the matcher), null (synchronously rejected)
     * and exceptionally completed futures all count as not pre-applied; none of them hold slots
     * thanks to the all-or-nothing request. Task groups the {@code taskGroupNeedsSlot} gate exempts
     * (the FINISHED vertices of a RUNNING pipeline) are skipped, so the printed meaning stays
     * aligned with what the pre-apply actually requests.
     */
    public boolean isPipelinePreApplied(SubPlan subPlan) {
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures =
                physicalPlan.getPreApplyResourceFutures();
        return Stream.concat(
                        subPlan.getCoordinatorVertexList().stream(),
                        subPlan.getPhysicalVertexList().stream())
                .filter(vertex -> taskGroupNeedsSlot(subPlan, vertex))
                .allMatch(
                        vertex -> {
                            CompletableFuture<SlotProfile> future =
                                    futures.get(vertex.getTaskGroupLocation());
                            return future != null && !future.isCompletedExceptionally();
                        });
    }

    /**
     * Matcher/pre-apply grant attempt for one pipeline: requests the task groups that are not yet
     * covered in one all-or-nothing allocation and publishes the granted futures into the plan's
     * pre-applied map. Deploying the covered pipeline is up to the caller: the whole-job pre-apply
     * leaves it to the pipeline state process, the matcher round restarts the state process. On
     * failure partial allocations are released by the request handler and the pipeline stays
     * registered for the next match round.
     *
     * <p>Single-owner allocation: the whole-job pre-apply, per-pipeline restore and the matcher all
     * reach this routine, so the check-grant-publish sequence runs under the plan's allocation lock
     * — two callers can never take the same missing-slot decision concurrently. Terminal state is
     * re-checked before the request and again after the grant returns: a grant that completes after
     * cancellation is released instead of published, so it can never recreate ownership for a job
     * that is already tearing down.
     *
     * <p>The {@code GRANT_COMPLETION_TIMEOUT_SECONDS} deadline covers the whole attempt — request
     * creation, including the bounded live-profile refresh sweep the request layer may run
     * synchronously, plus the wait for the grant — so a slow worker can delay one attempt but can
     * never hold the allocation lock (and the matcher thread) past it.
     *
     * @return {@code true} when every task group of the pipeline is now covered
     */
    public boolean tryAllocateWaitingPipeline(SubPlan subPlan) {
        return tryAllocateWaitingPipeline(subPlan, false, false);
    }

    /**
     * Grant variant used by the matcher round. {@code quietFailures} keeps the expected "the
     * cluster cannot fit this pipeline yet" outcome off WARN level: a waiter is re-evaluated on
     * every worker-truth update, so for the matcher a failed attempt is the normal case, not an
     * error. Admission (which decides WAIT/REJECT) keeps the legacy logging. {@code
     * scheduleOnGrant} hands the SCHEDULED -> DEPLOYING state process start into the publication
     * fence below, so the grant and its deployment decision share one coordinator-generation
     * handshake.
     */
    public boolean tryAllocateWaitingPipeline(
            SubPlan subPlan, boolean quietFailures, boolean scheduleOnGrant) {
        // The publication fence: the matcher instance survives coordinator epoch changes and
        // bumps its generation on every reset (clearCoordinatorService). A grant captured under
        // one generation is published only if the generation still matches, otherwise its slots
        // are released — a published-but-unscheduled grant in a dropped epoch would have no
        // durable owner to deploy or release it.
        ResourceMatcher publicationFence = getResourceMatcher();
        long publicationGeneration = publicationFence.generation();
        synchronized (physicalPlan.getAllocationLock()) {
            List<TaskGroupLocation> needApplyLocations = missingSlotLocations(subPlan);
            if (needApplyLocations.isEmpty()) {
                return true;
            }
            if (isJobOrPipelineEnding(subPlan)) {
                LOGGER.fine(
                        String.format(
                                "Skip slot allocation for ending pipeline %s",
                                subPlan.getPipelineFullName()));
                return false;
            }
            // No master-view gate here: the heartbeat view of free slots can be transiently stale
            // or reordered (release acknowledgments race each other into heartbeat), while the
            // real grant decision happens on the worker's live slot state inside the request
            // below. Gating on the view would reject an admission that the worker would happily
            // grant — fatal under the REJECT schedule strategy, where a pre-apply false fails the
            // whole job on the spot. ResourceRequestHandler#preCheckWorkerResource already
            // provides the cheap view-level check, and it sends no RPC at all when no worker
            // looks available.
            // One deadline covers the WHOLE attempt: request creation (including #13381's
            // synchronous live-profile refresh sweep, which runs before the aggregate future
            // exists and is itself budget-bounded by the same amount) plus the wait for the
            // grant. Bounding only the get() would let a slow refresh RPC hold the plan's
            // allocation lock — and, from the matcher, the single matcher thread — past the
            // intended grant deadline.
            long attemptDeadlineNanos =
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(GRANT_COMPLETION_TIMEOUT_SECONDS);
            CompletableFuture<List<SlotProfile>> aggregateFuture =
                    ResourceUtils.applyResourceForSubPlan(
                            resourceManager,
                            subPlan.getPipelineLocation().getJobId(),
                            needApplyLocations,
                            subPlan.getTags(),
                            quietFailures);
            if (aggregateFuture == null) {
                if (quietFailures) {
                    LOGGER.info(
                            String.format(
                                    "Slot allocation for pipeline %s rejected synchronously:"
                                            + " needApply=%d freeSlotEntries=%d",
                                    subPlan.getPipelineFullName(),
                                    needApplyLocations.size(),
                                    freeSlotEntryCount(subPlan.getTags())));
                }
                return false;
            }
            List<SlotProfile> slots;
            try {
                slots =
                        aggregateFuture.get(
                                Math.max(attemptDeadlineNanos - System.nanoTime(), 0L),
                                TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                // Bounded completion: one stalled allocation must not block unrelated eligible
                // waiters on the admission thread or the single matcher thread. The grant stays
                // owned by this request, so release it whenever it eventually completes.
                LOGGER.warning(
                        String.format(
                                "Slot grant attempt for pipeline %s is still pending after %ds,"
                                        + " giving up this round",
                                subPlan.getPipelineFullName(), GRANT_COMPLETION_TIMEOUT_SECONDS));
                releaseAbandonedGrant(aggregateFuture);
                return false;
            } catch (InterruptedException e) {
                // Interruption is a designed path here, not a corner case: a coordinator
                // step-down resets the matcher and shutdownNow() interrupts this thread while the
                // aggregate request is already on the wire. The workers may answer after the
                // interrupt, so the late grant needs exactly the same release callback as the
                // timeout path; otherwise those fixed slots stay assigned to the job with no
                // owner left to hand them back.
                releaseAbandonedGrant(aggregateFuture);
                Thread.currentThread().interrupt();
                return false;
            } catch (ExecutionException e) {
                LOGGER.info(
                        String.format(
                                "Resource matcher allocation for pipeline %s failed, stays"
                                        + " waiting: %s",
                                subPlan.getPipelineFullName(),
                                e.getCause() != null ? e.getCause().getMessage() : e.getMessage()));
                return false;
            }
            // Late grant: the job or the pipeline can reach a terminal state while the request is
            // in flight. Publishing here would recreate ownership after cancellation (and restart
            // a stopped state process), so the grant is rejected and released instead.
            if (isJobOrPipelineEnding(subPlan)) {
                LOGGER.info(
                        String.format(
                                "Discarding late slot grant for pipeline %s, the job is no longer"
                                        + " allocating",
                                subPlan.getPipelineFullName()));
                releaseSlotsQuietly(slots);
                return false;
            }
            // An interrupt can arrive while the grant races to completion: the timed get returns
            // normally even with the flag set, so publishing here would hand new slot ownership
            // to the epoch that just asked to stop (matcher reset, job teardown). Release exactly
            // what this attempt was granted and leave the pipeline to the surviving epoch.
            if (Thread.currentThread().isInterrupted()) {
                LOGGER.info(
                        String.format(
                                "Discarding the granted slots of pipeline %s, the allocation was"
                                        + " interrupted",
                                subPlan.getPipelineFullName()));
                releaseSlotsQuietly(slots);
                return false;
            }
            // Publication fence, atomic with ResourceMatcher.reset() (which holds the matcher
            // monitor while bumping the generation): a reset that lands after this attempt's
            // final flag check but before publication is caught here, and a reset that lands
            // during publication waits for the monitor and only clears a registry that no longer
            // contains this entry. Whichever way the handshake goes, the losing epoch releases
            // the grant instead of writing ownership into a dropped generation.
            Runnable publicationGate = beforePublicationHook;
            if (publicationGate != null) {
                publicationGate.run();
            }
            synchronized (publicationFence) {
                synchronized (grantPublicationLock) {
                    if (isRunning
                            && publicationFence.generation() == publicationGeneration
                            && !isJobOrPipelineEnding(subPlan)
                            && publishGrant(subPlan, needApplyLocations, slots, scheduleOnGrant)) {
                        return true;
                    }
                }
            }
            // No owner accepted this grant. Do not block other jobs or cancellation on the RPC.
            releaseSlotsQuietly(slots);
            return false;
        }
    }

    /** Called under the matcher generation fence and the job-local publication lock. */
    private boolean publishGrant(
            SubPlan subPlan,
            List<TaskGroupLocation> locations,
            List<SlotProfile> slots,
            boolean scheduleOnGrant) {
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures =
                physicalPlan.getPreApplyResourceFutures();
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> grant = new HashMap<>();
        for (int i = 0; i < locations.size(); i++) {
            SlotProfile slot = slots.get(i);
            CompletableFuture<SlotProfile> future = CompletableFuture.completedFuture(slot);
            grant.put(locations.get(i), future);
            futures.put(locations.get(i), future);
            historyExecutionAddress.add(
                    new ExecutionAddress(slot.getWorker().getHost(), slot.getWorker().getPort()));
        }
        if (scheduleOnGrant) {
            PipelineLocation pipeline = subPlan.getPipelineLocation();
            queuedDeployments.put(pipeline, grant);
            try {
                getExecutorService()
                        .execute(
                                () -> {
                                    synchronized (grantPublicationLock) {
                                        // Cancellation or interruption may have claimed this batch.
                                        if (queuedDeployments.get(pipeline) != grant) {
                                            return;
                                        }
                                        queuedDeployments.remove(pipeline);
                                    }
                                    subPlan.startSubPlanStateProcess();
                                });
            } catch (RejectedExecutionException e) {
                queuedDeployments.remove(pipeline);
                grant.forEach((location, future) -> futures.remove(location, future));
                LOGGER.warning("Deployment rejected for " + subPlan.getPipelineFullName(), e);
                return false;
            }
        }
        masterFailoverRestore = false;
        LOGGER.info(
                String.format(
                        "Resource matcher granted %d slots to pipeline %s",
                        slots.size(), subPlan.getPipelineFullName()));
        return true;
    }

    private List<TaskGroupLocation> missingSlotLocations(SubPlan subPlan) {
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures =
                physicalPlan.getPreApplyResourceFutures();
        return Stream.concat(
                        subPlan.getCoordinatorVertexList().stream(),
                        subPlan.getPhysicalVertexList().stream())
                .filter(vertex -> taskGroupNeedsSlot(subPlan, vertex))
                .map(PhysicalVertex::getTaskGroupLocation)
                .filter(
                        location -> {
                            CompletableFuture<SlotProfile> existing = futures.get(location);
                            return existing == null || existing.isCompletedExceptionally();
                        })
                .collect(Collectors.toList());
    }

    /**
     * Whether this task group of the pipeline still needs a slot. A finished task group of a
     * RUNNING pipeline is resuming its completed attempt after a master failover: it deploys no
     * task, so it needs no slot and no future entry — the #13634 rule, mirrored into the
     * declarative fixed-slot path.
     *
     * <p>The gate is the pipeline state rather than the {@code masterFailoverRestore} flag on
     * purpose: the flag is cleared by the first successful grant of the restore attempt, but the
     * finished groups keep needing no slot for the whole lifetime of the resumed attempt — later
     * grant attempts and matcher rounds included. The gate reopens for a restarted pipeline because
     * its state process resets finished vertices to CREATED before slots are requested again.
     */
    private boolean taskGroupNeedsSlot(SubPlan subPlan, PhysicalVertex vertex) {
        return !PipelineStatus.RUNNING.equals(subPlan.getPipelineState())
                || vertex.getExecutionState() != ExecutionState.FINISHED;
    }

    /**
     * Whether this job must be admitted as a whole, i.e. its total slot demand fits in the
     * cluster's total fixed-slot capacity.
     *
     * <p>Such a job must never start with a partially resourced plan: a multi-pipeline job whose
     * pipelines cannot all be granted waits in the pending queue until one capacity release
     * satisfies every pipeline at once. That is the long-standing admission contract of fixed-slot
     * clusters, independent of the schedule strategy.
     *
     * <p>Only a job whose demand exceeds the whole cluster capacity — so no release could ever
     * satisfy it at once — is admitted pipeline by pipeline. That is what turns an over-capacity
     * job from PENDING forever into a running job with the pipelines the cluster can hold (the
     * #13345 family). An empty or unreadable worker registry is not evidence of over-capacity: fall
     * back to waiting.
     *
     * <p>The demand side is the plan's <b>total</b> task-group count, fixed by the plan structure,
     * not the shrinking remainder of pipelines still waiting to deploy. Judging the remainder would
     * flip an over-capacity job into all-or-nothing admission halfway through its run, once enough
     * of its pipelines have finished: that buys nothing — a partially started job has already given
     * up the "no partial side effects" property the contract protects — and it re-gates every still
     * waiting pipeline on the whole undeployed remainder, so the one slowest running pipeline
     * holding its slots blocks all remaining pipelines of the job from being granted (observed in
     * production: 79 waiters stayed view-gated behind a single running tail pipeline until it
     * released its two slots). The decision is therefore stable for the lifetime of the job: a job
     * that fits is admitted all-or-nothing from its first attempt, an over-capacity job stays
     * pipeline by pipeline even as it drains.
     */
    public boolean canBeAdmittedAtomically() {
        int capacity = totalSlotCapacity(jobTags());
        return capacity <= 0 || totalSlotDemand() <= capacity;
    }

    /**
     * Tag filter every pipeline of this job is scheduled with. The physical plan generator assigns
     * the same filter to all subplans of a job, and an untagged job's filter is empty, which
     * matches every worker.
     */
    private Map<String, String> jobTags() {
        List<SubPlan> pipelines = physicalPlan.getPipelineList();
        return pipelines.isEmpty() ? null : pipelines.get(0).getTags();
    }

    /**
     * Slots still needed by the pipelines that have not been deployed yet. Only the matcher's
     * whole-job view gate measures this — the admission classification itself must not depend on
     * deployment progress (see {@link #canBeAdmittedAtomically()}).
     */
    private int remainingSlotDemand() {
        return physicalPlan.getPipelineList().stream()
                .filter(
                        pipeline -> {
                            PipelineStatus status = pipeline.getCurrPipelineStatus();
                            return PipelineStatus.CREATED.equals(status)
                                    || PipelineStatus.SCHEDULED.equals(status);
                        })
                .mapToInt(pipeline -> missingSlotLocations(pipeline).size())
                .sum();
    }

    /**
     * Slot demand of every pipeline of this plan, deployed or not: the static structure of the job,
     * not its progress. The admission classification must not change while the job runs, so it is
     * judged against this fixed demand (see {@link #canBeAdmittedAtomically()}).
     */
    private int totalSlotDemand() {
        return physicalPlan.getPipelineList().stream()
                .mapToInt(
                        pipeline ->
                                pipeline.getCoordinatorVertexList().size()
                                        + pipeline.getPhysicalVertexList().size())
                .sum();
    }

    /**
     * Total fixed slots of the workers this job is allowed to use — assigned and free together.
     * Capacity has to be measured over the same worker set the allocator picks from: counting a
     * cluster-wide total would classify a tagged job as placeable as a whole while its own eligible
     * workers can never hold all of it, and the job would then wait forever instead of being
     * admitted pipeline by pipeline.
     */
    private int totalSlotCapacity(Map<String, String> tags) {
        try {
            return resourceManager.getUnassignedSlots(tags).size()
                    + resourceManager.getAssignedSlots(tags).size();
        } catch (RuntimeException e) {
            return 0;
        }
    }

    /**
     * Cheap view-level pre-check for the matcher round only: whether the master's registered worker
     * view currently shows the slots this waiter needs for its tags.
     *
     * <p>In whole-job admission mode the waiter needs the remaining demand of the entire job, not
     * just its own pipeline: granting one pipeline while a sibling cannot be granted would start a
     * job that must have waited for the full set.
     *
     * <p>The admission path deliberately does not gate on this view: its free-slot snapshot can be
     * transiently stale or reordered (release acknowledgments race each other into {@code
     * heartbeat()}), and under {@code REJECT} a false here fails the job on the spot, so only the
     * worker's live slot state may decide. The matcher has the opposite trade-off: a false merely
     * delays the waiter to the next heartbeat that refreshes the same view, so gating there avoids
     * walking the retry levels — and logging their warnings — for every waiter on every heartbeat
     * while nothing is free. A view that cannot be read falls back to the ungated attempt.
     */
    public boolean canFitInMasterView(SubPlan subPlan) {
        int need =
                canBeAdmittedAtomically()
                        ? remainingSlotDemand()
                        : missingSlotLocations(subPlan).size();
        if (need <= 0) {
            return true;
        }
        try {
            return resourceManager.getUnassignedSlots(subPlan.getTags()).size() >= need;
        } catch (RuntimeException e) {
            return true;
        }
    }

    /**
     * Diagnostics counterpart of {@link #canFitInMasterView}: the number of slot entries the
     * master's worker view currently reports as unassigned and matching the given tag filter.
     * Logs-only; not used for allocation decisions.
     */
    public int freeSlotEntryCount(Map<String, String> tags) {
        try {
            return resourceManager.getUnassignedSlots(tags).size();
        } catch (RuntimeException e) {
            return -1;
        }
    }

    /**
     * Hands back a grant that arrives after this attempt abandoned it (timeout or interruption).
     * The request may already be on the wire, so the callback fires when the workers answer; the
     * slots would otherwise stay assigned to the job with nobody left to release them.
     *
     * <p>Start the asynchronous release on completion. Queuing it on the retiring job executor
     * risks losing it to shutdownNow, and joining it here would block the response thread.
     */
    private void releaseAbandonedGrant(CompletableFuture<List<SlotProfile>> aggregateFuture) {
        aggregateFuture.thenAccept(this::releaseDiscardedGrantAsync);
    }

    private void releaseDiscardedGrantAsync(List<SlotProfile> slots) {
        try {
            resourceManager
                    .releaseResources(jobImmutableInformation.getJobId(), slots)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    logDiscardedGrantFailure(failure);
                                }
                            });
        } catch (Exception failure) {
            logDiscardedGrantFailure(failure);
        }
    }

    private void logDiscardedGrantFailure(Throwable failure) {
        LOGGER.warning(
                "Releasing the discarded slot grant of job "
                        + jobImmutableInformation.getJobId()
                        + " failed",
                failure);
    }

    /**
     * Whether the job or the pipeline has left the allocatable state. Allocations are legal while a
     * pipeline is CREATED (whole-job admission precedes the state process) or SCHEDULED (the
     * declarative wait); anything failing, canceling or terminal rejects further grants.
     */
    private boolean isJobOrPipelineEnding(SubPlan subPlan) {
        JobStatus jobStatus = physicalPlan.getJobStatus();
        if (jobStatus.isEndState()
                || JobStatus.FAILING.equals(jobStatus)
                || JobStatus.CANCELING.equals(jobStatus)) {
            return true;
        }
        PipelineStatus pipelineStatus = subPlan.getCurrPipelineStatus();
        return pipelineStatus.isEndState()
                || PipelineStatus.FAILING.equals(pipelineStatus)
                || PipelineStatus.CANCELING.equals(pipelineStatus);
    }

    private void releaseSlotsQuietly(List<SlotProfile> slots) {
        try {
            resourceManager.releaseResources(jobImmutableInformation.getJobId(), slots).join();
        } catch (Exception e) {
            logDiscardedGrantFailure(e);
        }
    }

    /** Fixed slot mode means workers own a bounded slot pool; dynamic-slot workers scale out. */
    public boolean isFixedSlotMode() {
        return engineConfig != null && !engineConfig.getSlotServiceConfig().isDynamicSlot();
    }

    private ResourceMatcher getResourceMatcher() {
        return getCoordinatorService().getResourceMatcher();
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
                        // The slot is back in the pool, so the pre-applied future that pointed at
                        // it is dead weight: keeping it would let the declarative matcher treat
                        // this task group as covered by a released slot and deploy onto a profile
                        // the worker no longer owns.
                        physicalPlan.getPreApplyResourceFutures().remove(taskGroupLocation);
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
            List<SlotProfile> alreadyReleased = new ArrayList<>();
            if (releasedSlotWhenTaskGroupFinished.containsKey(subPlan.getPipelineId())) {
                alreadyReleased.addAll(
                        releasedSlotWhenTaskGroupFinished.get(subPlan.getPipelineId()));
            }
            // Grants that completed but were never deployed live only in the pre-applied futures
            // map: the owned-slot map has no entry for them, so a pipeline canceled before its
            // first deployment would leak every pre-applied slot. Release them together with the
            // owned ones; a grant still in flight (pending future) is covered by the terminal
            // re-check inside the publication fence.
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures =
                    physicalPlan.getPreApplyResourceFutures();
            Set<SlotProfile> ownedProfiles =
                    taskGroupLocationSlotProfileMap == null
                            ? Collections.emptySet()
                            : new HashSet<>(taskGroupLocationSlotProfileMap.values());
            List<SlotProfile> undeployedGrants = new ArrayList<>();
            // The caller has already published the terminal state. Either the publisher
            // observes it, or this snapshot sees every future of its grant.
            synchronized (grantPublicationLock) {
                queuedDeployments.remove(subPlan.getPipelineLocation());
                Stream.concat(
                                subPlan.getCoordinatorVertexList().stream(),
                                subPlan.getPhysicalVertexList().stream())
                        .map(PhysicalVertex::getTaskGroupLocation)
                        .map(futures::get)
                        .filter(future -> future != null && !future.isCompletedExceptionally())
                        .forEach(
                                future -> {
                                    SlotProfile profile = future.getNow(null);
                                    if (profile != null
                                            && !ownedProfiles.contains(profile)
                                            && !alreadyReleased.contains(profile)
                                            && !undeployedGrants.contains(profile)) {
                                        undeployedGrants.add(profile);
                                    }
                                });
            }
            if (taskGroupLocationSlotProfileMap == null && undeployedGrants.isEmpty()) {
                return;
            }

            RetryUtils.retryWithException(
                    () -> {
                        LOGGER.info(
                                String.format(
                                        "release the pipeline %s resource",
                                        subPlan.getPipelineFullName()));
                        List<SlotProfile> releaseProfiles = new ArrayList<>();
                        if (taskGroupLocationSlotProfileMap != null) {
                            taskGroupLocationSlotProfileMap.values().stream()
                                    .filter(p -> !alreadyReleased.contains(p))
                                    .forEach(releaseProfiles::add);
                        }
                        releaseProfiles.addAll(undeployedGrants);
                        resourceManager
                                .releaseResources(
                                        jobImmutableInformation.getJobId(), releaseProfiles)
                                .join();
                        ownedSlotProfilesIMap.remove(subPlan.getPipelineLocation());
                        releasedSlotWhenTaskGroupFinished.remove(subPlan.getPipelineId());
                        // Invalidate the pre-applied futures of this pipeline: every slot they
                        // pointed at just returned to the pool. A following in-place restore
                        // (the FAILED/CANCELED branch of the pipeline state process) must see no
                        // coverage here, otherwise it would redeploy onto the released profiles
                        // and fail with WrongTargetSlotException on every restore attempt.
                        Stream.concat(
                                        subPlan.getCoordinatorVertexList().stream(),
                                        subPlan.getPhysicalVertexList().stream())
                                .map(PhysicalVertex::getTaskGroupLocation)
                                .forEach(futures::remove);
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
        getResourceMatcher().unregisterAll(this);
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
        List<SlotProfile> abandoned = new ArrayList<>();
        synchronized (grantPublicationLock) {
            isRunning = false;
            // Only detach grants whose deployment has not started. Already running pipelines
            // belong to the successor and must keep their worker allocations.
            for (Map<TaskGroupLocation, CompletableFuture<SlotProfile>> grant :
                    queuedDeployments.values()) {
                grant.forEach(
                        (location, future) -> {
                            if (physicalPlan
                                    .getPreApplyResourceFutures()
                                    .remove(location, future)) {
                                abandoned.add(future.join());
                            }
                        });
            }
            queuedDeployments.clear();
        }
        jobMasterCompleteFuture.completeExceptionally(new InterruptedException());
        if (!abandoned.isEmpty()) {
            releaseDiscardedGrantAsync(abandoned);
        }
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
