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
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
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
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord.Target;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;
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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode.HANDLE_SAVE_MODE_FAILED;
import static org.apache.seatunnel.common.constants.JobMode.BATCH;
import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OWNED;
import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.RETRYABLE;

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

    private CheckpointManager checkpointManager;

    private CompletableFuture<JobResult> jobMasterCompleteFuture;

    private JobImmutableInformation jobImmutableInformation;

    private long initializationTimestamp;
    @Getter private JobRunIdentity runIdentity;
    private CompletableFuture<Boolean> savepointInFlight;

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
    // A canceled scheduler and the runner can both observe the handoff. Only one may return
    // newly allocated slots. Retained slots already belong to their restored pipelines.
    private final Set<SlotProfile> initialGrants = new HashSet<>();
    // Guarded by initialGrants. During startup only the runner may return unclaimed grants:
    // a pipeline's ownership write may already be in flight when leadership is lost.
    private boolean starting;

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

    public void init(long initializationTimestamp, boolean restart) throws Exception {
        init(new JobRunIdentity(initializationTimestamp, null), restart);
    }

    /** Bind the persisted owner before creating the plan, including after an election. */
    public synchronized void init(JobRunIdentity identity, boolean restart) throws Exception {
        this.runIdentity = identity;
        this.initializationTimestamp = identity.getInitializationTimestamp();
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
        for (SubPlan pipeline : physicalPlan.getPipelineList()) {
            checkpointManager
                    .getCheckpointCoordinator(pipeline.getPipelineId())
                    .initializeHandover(pipeline, restart);
        }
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
        jobStatusFuture.whenComplete(this::finishJob);
    }

    /** Every waiter must observe the outcome, including failures while archiving the job. */
    private void finishJob(JobResult result, Throwable error) {
        if (error != null) {
            jobMasterCompleteFuture.completeExceptionally(error);
            return;
        }
        if (!isActive()) {
            return;
        }
        errorMessage = result.getError();
        releaseInitialGrants();
        try {
            cleanJob();
            jobMasterCompleteFuture.complete(result);
        } catch (Exception failure) {
            if (ExceptionUtil.isOperationNeedRetryException(failure) && isRunning) {
                // Retain the original plan, pipeline detail and error. Rebuilding a JobMaster here
                // would race live callbacks and lose the failure that the client is waiting for.
                LOGGER.warning("Retrying terminal cleanup for job " + jobId, failure);
                CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS)
                        .execute(() -> finishJob(result, null));
                return;
            }
            LOGGER.severe("Could not archive job " + jobId, failure);
            jobMasterCompleteFuture.completeExceptionally(failure);
        }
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

        try {
            if (isSubPlan) {
                preApplyResourcesForSubPlan(
                        subPlan, preApplyResourceFutures, reusedSlotProfiles, false);
            } else {
                preApplyResourcesForAll(preApplyResourceFutures, reusedSlotProfiles);
            }
        } catch (RuntimeException failure) {
            // Some requests may still complete after lookup of a later vertex failed.
            List<SlotProfile> partial = collectGrants(preApplyResourceFutures.values());
            partial.removeAll(reusedSlotProfiles);
            releaseNewGrants(partial);
            throw failure;
        }

        List<SlotProfile> grants = collectGrants(preApplyResourceFutures.values());
        if (grants.size() != preApplyResourceFutures.size()) {
            grants.removeAll(reusedSlotProfiles);
            releaseNewGrants(grants);
            return false;
        }
        for (SlotProfile grant : grants) {
            Address worker = grant.getWorker();
            historyExecutionAddress.add(new ExecutionAddress(worker.getHost(), worker.getPort()));
        }
        if (isSubPlan) {
            masterFailoverRestore = false;
            physicalPlan.getPreApplyResourceFutures().putAll(preApplyResourceFutures);
        } else {
            grants.removeAll(reusedSlotProfiles);
            synchronized (initialGrants) {
                initialGrants.addAll(grants);
            }
            physicalPlan.setPreApplyResourceFutures(preApplyResourceFutures);
        }
        return true;
    }

    private List<SlotProfile> collectGrants(Iterable<CompletableFuture<SlotProfile>> requests) {
        List<SlotProfile> grants = new ArrayList<>();
        for (CompletableFuture<SlotProfile> future : requests) {
            try {
                SlotProfile grant = future == null ? null : future.join();
                if (grant != null) {
                    grants.add(grant);
                }
            } catch (CompletionException | CancellationException failure) {
                LOGGER.warning("Slot request failed for job " + jobId, failure);
            }
        }
        return grants;
    }

    /**
     * Consume the runner's right to reattach pipelines. New slots remain provisional until each
     * pipeline publishes its ownership. A rejected dispatch retains the right to reattach.
     *
     * @return whether the runner must first reattach existing pipelines
     */
    public boolean acceptInitialGrants() {
        boolean takeover = masterFailoverRestore;
        masterFailoverRestore = false;
        return takeover;
    }

    /** Return an abandoned initial allocation once, even if cancellation raced pre-application. */
    public void releaseInitialGrants() {
        List<SlotProfile> unclaimed;
        synchronized (initialGrants) {
            unclaimed = new ArrayList<>(initialGrants);
            initialGrants.clear();
        }
        releaseNewGrants(unclaimed);
    }

    private void releaseNewGrants(List<SlotProfile> grants) {
        if (grants.isEmpty()) {
            return;
        }
        try {
            RetryUtils.retryWithException(
                    () -> {
                        resourceManager.releaseResources(jobId, grants).join();
                        return null;
                    },
                    new RetryUtils.RetryMaterial(
                            Constant.OPERATION_RETRY_TIME,
                            true,
                            ExceptionUtil::isOperationNeedRetryException,
                            Constant.OPERATION_RETRY_SLEEP));
        } catch (Exception failure) {
            LOGGER.warning("Cannot release unclaimed slots for job " + jobId, failure);
        }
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
            // Only CREATED deploys on this round. A takeover reattaches existing executions
            // or drains them before a later restart asks for its own slots.
            boolean reattach =
                    masterFailoverRestore && subPlan.getPipelineState() != PipelineStatus.CREATED;
            if (reattach && subPlan.getPipelineState() != PipelineStatus.RUNNING) {
                continue;
            }
            preApplyResourcesForSubPlan(
                    subPlan, preApplyResourceFutures, reusedSlotProfiles, reattach);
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
     * @param reattach whether to collect only the surviving allocations for this attempt
     */
    private void preApplyResourcesForSubPlan(
            SubPlan subPlan,
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures,
            Set<SlotProfile> reusedSlotProfiles,
            boolean reattach) {

        Integer requestedHeapMb =
                ResourceUtils.requestedHeapMb(
                        jobImmutableInformation.getJobConfig().getEnvOptions());
        // Preserve the deployment order. Both kinds of vertex use the same grant and rollback
        // rules.
        vertices(subPlan)
                .filter(
                        vertex ->
                                !reattach || vertex.getExecutionState() != ExecutionState.FINISHED)
                .forEach(
                        vertex -> {
                            TaskGroupLocation location = vertex.getTaskGroupLocation();
                            SlotProfile retained = getReusableSlot(location);
                            if (retained != null) {
                                reusedSlotProfiles.add(retained);
                                preApplyResourceFutures.put(
                                        location, CompletableFuture.completedFuture(retained));
                            } else if (!reattach) {
                                preApplyResourceFutures.put(
                                        location,
                                        ResourceUtils.applyResourceForTask(
                                                resourceManager,
                                                vertex,
                                                subPlan.getTags(),
                                                runIdentity,
                                                requestedHeapMb));
                            }
                        });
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
        synchronized (initialGrants) {
            if (!isActive()) {
                return;
            }
            starting = true;
        }
        try {
            physicalPlan.startJob();
        } catch (Throwable failure) {
            LOGGER.severe("Cannot start job " + jobId, failure);
            releaseInitialGrants();
            if (isRunning) {
                try {
                    physicalPlan.abortStartup(failure);
                } catch (Throwable abortFailure) {
                    failure.addSuppressed(abortFailure);
                    jobMasterCompleteFuture.completeExceptionally(failure);
                }
            }
        } finally {
            synchronized (initialGrants) {
                starting = false;
            }
            releaseInitialGrants();
        }
        try {
            jobMasterCompleteFuture.get();
        } catch (InterruptedException shutdown) {
            interrupt();
            Thread.currentThread().interrupt();
            return;
        } catch (ExecutionException failure) {
            throw new CompletionException(failure.getCause());
        }
        if (engineConfig.getConnectorJarStorageConfig().getEnable()) {
            List<ConnectorJarIdentifier> pluginJarIdentifiers =
                    jobImmutableInformation.getPluginJarIdentifiers();
            seaTunnelServer
                    .getConnectorPackageService()
                    .cleanUpWhenJobFinished(
                            jobImmutableInformation.getJobId(), pluginJarIdentifiers);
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
        handleCheckpointError(pipelineId, neverRestore, () -> true);
    }

    public void handleCheckpointError(
            long pipelineId, boolean neverRestore, BooleanSupplier sameAttempt) {
        if (neverRestore) {
            this.neverNeedRestore();
        }
        for (SubPlan pipeline : physicalPlan.getPipelineList()) {
            if (pipeline.getPipelineId() == pipelineId) {
                pipeline.handleCheckpointError(sameAttempt);
                return;
            }
        }
    }

    private static Stream<PhysicalVertex> vertices(SubPlan pipeline) {
        return Stream.concat(
                pipeline.getCoordinatorVertexList().stream(),
                pipeline.getPhysicalVertexList().stream());
    }

    private JobCleanupRecord createJobCleanupRecord() {
        Long jobId = getJobImmutableInformation().getJobId();
        Set<Object> stateKeys = new LinkedHashSet<>();
        Set<Object> timestampKeys = new LinkedHashSet<>();
        stateKeys.add(jobId);
        stateKeys.add(physicalPlan.savepointStateKey());
        timestampKeys.add(jobId);

        getPhysicalPlan()
                .getPipelineList()
                .forEach(
                        pipeline -> {
                            stateKeys.add(pipeline.getPipelineLocation());
                            timestampKeys.add(pipeline.getPipelineLocation());
                            vertices(pipeline)
                                    .map(PhysicalVertex::getTaskGroupLocation)
                                    .forEach(
                                            location -> {
                                                stateKeys.add(location);
                                                stateKeys.add(
                                                        PhysicalVertex.executionIdKey(location));
                                                timestampKeys.add(location);
                                            });
                            if (checkpointManager != null) {
                                CheckpointCoordinator checkpointCoordinator =
                                        checkpointManager.getCheckpointCoordinator(
                                                pipeline.getPipelineId());
                                stateKeys.add(checkpointCoordinator.getCheckpointStateImapKey());
                                stateKeys.add(checkpointCoordinator.getReadyToCloseImapKey());
                                stateKeys.add(checkpointCoordinator.getHandoverKey());
                            }
                        });
        return new JobCleanupRecord(
                runIdentity,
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
        Map<TaskGroupLocation, SlotProfile> assignments =
                ownedSlotProfilesIMap.get(pipelineLocation);
        if (assignments != null) {
            releaseAssignment(taskGroupLocation, assignments.get(taskGroupLocation));
        }
    }

    private void releaseAssignment(
            TaskGroupLocation taskGroupLocation, SlotProfile taskGroupSlotProfile) {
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
                                        taskGroupLocation.getPipelineId(),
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
            // A former Master can wake from restart backoff after a successor published its
            // assignments. Recheck after the remote read, before recording any release intent.
            if (!isRunning || taskGroupLocationSlotProfileMap == null) {
                return;
            }
            List<SlotProfile> alreadyReleased = new ArrayList<>();
            var released = releasedSlotWhenTaskGroupFinished.get(subPlan.getPipelineId());
            if (released != null) {
                alreadyReleased.addAll(released);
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
                        if (removeReleasedSlots(
                                        subPlan.getPipelineLocation(),
                                        taskGroupLocationSlotProfileMap)
                                && released != null) {
                            releasedSlotWhenTaskGroupFinished.remove(
                                    subPlan.getPipelineId(), released);
                        }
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

    private boolean removeReleasedSlots(
            PipelineLocation pipeline, Map<TaskGroupLocation, SlotProfile> released) {
        // IMap.remove(key, value) compares serialized bytes. Equal assignments can have
        // different map iteration orders. Compare slot identities under the key lock only
        // after the worker replies, so a late release cannot remove a new assignment.
        ownedSlotProfilesIMap.lock(pipeline);
        try {
            if (!released.equals(ownedSlotProfilesIMap.get(pipeline))) {
                return false;
            }
            ownedSlotProfilesIMap.delete(pipeline);
            return true;
        } finally {
            ownedSlotProfilesIMap.unlock(pipeline);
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

    /** A claim must name the original run, worker, allocation, attempt and execution phase. */
    public Map<OwnershipClaim, Byte> checkTaskGroupOwnership(
            int pipelineId, Collection<OwnershipClaim> taskGroups, Address worker) {
        Map<OwnershipClaim, Byte> decisions = new HashMap<>();
        var member = nodeEngine.getClusterService().getMember(worker);
        if (member == null) {
            return decisions;
        }
        PipelineLocation pipeline = new PipelineLocation(jobId, pipelineId);
        Map<TaskGroupLocation, SlotProfile> profiles = ownedSlotProfilesIMap.get(pipeline);
        if (profiles == null || profiles.isEmpty()) {
            return decisions;
        }
        Map<TaskGroupLocation, PhysicalVertex> vertices = new HashMap<>();
        for (SubPlan plan : physicalPlan.getPipelineList()) {
            if (plan.getPipelineId() == pipelineId) {
                vertices(plan)
                        .forEach(vertex -> vertices.put(vertex.getTaskGroupLocation(), vertex));
                break;
            }
        }
        for (OwnershipClaim claim : taskGroups) {
            SlotProfile slot = profiles.get(claim.getLocation());
            PhysicalVertex vertex = vertices.get(claim.getLocation());
            if (slot == null
                    || vertex == null
                    || !worker.equals(slot.getWorker())
                    || !member.getUuid().equals(claim.getMember())
                    || !SlotProfile.issuedBy(slot.getSequence(), claim.getMember())
                    || !runIdentity.equals(claim.getRun())
                    || claim.getSequence() == null
                    || !claim.getSequence().equals(slot.getSequence())
                    || !Objects.equals(vertex.currentDeploymentId(), claim.getExecutionId())) {
                continue;
            }
            ExecutionState state = vertex.getExecutionState();
            if (state == ExecutionState.DEPLOYING || state == ExecutionState.RUNNING) {
                // The worker can accept the final sample before the master sees FINISHED.
                decisions.put(claim, claim.isRetained() ? RETRYABLE : OWNED);
            } else if (state == ExecutionState.FINISHED && claim.isRetained()) {
                decisions.put(claim, OWNED);
            }
        }
        if (!isActive() || !nodeEngine.getThisAddress().equals(nodeEngine.getMasterAddress())) {
            throw new IllegalStateException("Ownership changed during lease check for " + pipeline);
        }
        return decisions;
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

    /** Freeze destinations before any slot can be returned or the plan reset. */
    public void finishPipelineMetrics(PipelineLocation pipelineLocation, PipelineStatus status) {
        Set<Target> targets = enqueuePipelineCleanupIfNeeded(pipelineLocation, status);
        List<RawJobMetrics> currJobMetrics =
                this.getCurrJobMetrics(Collections.singletonList(pipelineLocation));
        JobMetrics jobMetrics = JobMetricsUtil.toJobMetrics(currJobMetrics);
        long jobId = this.getJobImmutableInformation().getJobId();
        synchronized (metricsLock) {
            jobHistoryService.storeFinishedPipelineMetrics(jobId, jobMetrics);
        }
        confirmMetricsArchive(pipelineLocation, targets);
        cleanTaskGroupContext(targets);
    }

    private void confirmMetricsArchive(PipelineLocation pipeline, Set<Target> targets) {
        if (targets.isEmpty()) {
            return;
        }
        IMap<PipelineLocation, PipelineCleanupRecord> pending =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_PIPELINE_CLEANUP);
        PipelineCleanupRecord current;
        while ((current = pending.get(pipeline)) != null) {
            PipelineCleanupRecord archived = current.afterArchive(targets);
            if (current.equals(archived) || pending.replace(pipeline, current, archived)) {
                return;
            }
        }
    }

    public Set<Target> enqueuePipelineCleanupIfNeeded(
            PipelineLocation pipelineLocation, PipelineStatus pipelineStatus) {
        if (pipelineLocation == null || pipelineStatus == null || !pipelineStatus.isEndState()) {
            return Collections.emptySet();
        }
        boolean savepointEnd =
                PipelineStatus.FINISHED.equals(pipelineStatus)
                        && checkpointManager != null
                        && checkpointManager.isPipelineSavePointEnd(pipelineLocation);
        Set<Target> targets = cleanupTargets(pipelineLocation);
        registerCleanup(pipelineLocation, pipelineStatus, savepointEnd, targets, true);
        return targets;
    }

    private Set<Target> cleanupTargets(PipelineLocation pipeline) {
        Map<TaskGroupLocation, SlotProfile> slots = ownedSlotProfilesIMap.get(pipeline);
        if (slots == null || physicalPlan == null) {
            return Collections.emptySet();
        }
        Set<Target> targets = new LinkedHashSet<>();
        for (SubPlan plan : physicalPlan.getPipelineList()) {
            if (!pipeline.equals(plan.getPipelineLocation())) {
                continue;
            }
            vertices(plan)
                    .forEach(
                            vertex -> {
                                TaskGroupLocation location = vertex.getTaskGroupLocation();
                                SlotProfile slot = slots.get(location);
                                Long id = vertex.currentDeploymentId();
                                if (slot != null && id != null) {
                                    targets.add(
                                            new Target(
                                                    location,
                                                    id,
                                                    slot.getWorker(),
                                                    slot.getSequence()));
                                }
                            });
        }
        return targets;
    }

    private void registerCleanup(
            PipelineLocation pipelineLocation,
            PipelineStatus pipelineStatus,
            boolean savepointEnd,
            Set<Target> targets,
            boolean archiveRequired) {
        IMap<PipelineLocation, PipelineCleanupRecord> pendingCleanupIMap =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_PIPELINE_CLEANUP);
        long now = System.currentTimeMillis();
        PipelineCleanupRecord newRecord =
                new PipelineCleanupRecord(
                        pipelineLocation,
                        pipelineStatus,
                        savepointEnd,
                        Collections.emptyMap(),
                        Collections.emptySet(),
                        savepointEnd || !archiveRequired,
                        now,
                        0,
                        0,
                        targets,
                        archiveRequired ? targets : Collections.emptySet());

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
        Set<Target> targets = cleanupTargets(pipelineLocation);
        if (!targets.isEmpty()) {
            registerCleanup(pipelineLocation, PipelineStatus.FAILED, false, targets, false);
            cleanTaskGroupContext(targets);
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

    private void cleanTaskGroupContext(Set<Target> targets) {
        for (Target target : targets) {
            try {
                CleanTaskGroupContextOperation.send(nodeEngine, target);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                LOGGER.warning("Deferred cleanup for " + target, e);
            }
        }
    }

    public PhysicalPlan getPhysicalPlan() {
        return physicalPlan;
    }

    public void updateTaskExecutionState(TaskExecutionState report) {
        TaskGroupLocation group = report.getTaskGroupLocation();
        for (SubPlan pipeline : physicalPlan.getPipelineList()) {
            if (pipeline.getPipelineId() != group.getPipelineId()) {
                continue;
            }
            for (PhysicalVertex coordinator : pipeline.getCoordinatorVertexList()) {
                if (group.equals(coordinator.getTaskGroupLocation())) {
                    coordinator.updateStateByExecutionService(report);
                    return;
                }
            }
            for (PhysicalVertex task : pipeline.getPhysicalVertexList()) {
                if (group.equals(task.getTaskGroupLocation())) {
                    // Completing the vertex may synchronously start a retry and replace its slot.
                    // Release only the allocation observed before accepting this execution's
                    // report.
                    SlotProfile assignment = getOwnedSlotProfiles(group);
                    if (task.updateStateByExecutionService(report)) {
                        releaseAssignment(group, assignment);
                    }
                    return;
                }
            }
        }
    }

    /** Execute savePoint, which will cause the job to end. */
    public synchronized CompletableFuture<Boolean> savePoint() {
        // Concurrent clients wait on the same fan-out. Only its owner may resolve the receipt.
        if (savepointInFlight == null || savepointInFlight.isDone()) {
            savepointInFlight = CompletableFuture.supplyAsync(this::executeSavepoint);
        }
        return savepointInFlight.thenApply(confirmed -> confirmed);
    }

    private boolean executeSavepoint() {
        LOGGER.info("Begin savepoint for job " + jobId);
        UUID request = UUID.randomUUID();
        persistSavepointDecision(() -> physicalPlan.prepareSavepoint(request));
        persistSavepointDecision(() -> physicalPlan.issueSavepoint(request));
        SavepointCompletionResult result;
        try {
            if (!isActive()) {
                return false;
            }
            var responses = checkpointManager.triggerSavePointsAndWaitComplete();
            result = waitSavepointCompleted(responses);
            if (responses.length != physicalPlan.getPipelineList().size()) {
                throw new SeaTunnelEngineException(
                        "Incomplete savepoint response set for job " + jobId);
            }
        } catch (RuntimeException failure) {
            persistSavepointDecision(() -> physicalPlan.resolveSavepoint(request, false, false));
            throw failure;
        }
        boolean confirmed =
                persistSavepointDecision(
                        () ->
                                physicalPlan.resolveSavepoint(
                                        request,
                                        result.isCompleted(),
                                        isSavepointStartPreconditionFailure(result)));
        Optional<Exception> failure = getSavepointFailureException(result);
        if (failure.isPresent()) {
            throw new SeaTunnelEngineException(failure.get());
        }
        return confirmed;
    }

    /** Retry only the same request's conditional writes, never the barrier fan-out. */
    private <T> T persistSavepointDecision(Supplier<T> decision) {
        while (isActive()) {
            try {
                return decision.get();
            } catch (RuntimeException unavailable) {
                if (!ExceptionUtil.isOperationNeedRetryException(unavailable)
                        || !awaitStartupRetry()) {
                    throw unavailable;
                }
                LOGGER.warning("Retrying savepoint receipt for job " + jobId, unavailable);
            }
        }
        throw new SeaTunnelEngineException("Retired while handling savepoint for job " + jobId);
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

        boolean savepointCompleted = passiveCompletableFutures.length > 0;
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
                    exceptions.add(
                            new SeaTunnelEngineException(
                                    "Pipeline did not suspend for savepoint of job " + jobId));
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
        // Ownership transfers per pipeline. A later pipeline may still fail to attach.
        synchronized (initialGrants) {
            initialGrants.removeAll(pipelineOwnedSlotProfiles.values());
        }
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

    /** Back off while the state store is unavailable. Losing ownership wakes this runner. */
    public boolean awaitStartupRetry() {
        try {
            jobMasterCompleteFuture.get(1, TimeUnit.SECONDS);
        } catch (TimeoutException retry) {
            return isActive();
        } catch (InterruptedException shutdown) {
            interrupt();
            Thread.currentThread().interrupt();
        } catch (ExecutionException | CancellationException stopped) {
            // The runner observes the original failure when waiting for the job result.
        }
        return false;
    }

    /** Whether this local runner still owns scheduling and recovery work. */
    public boolean isActive() {
        return isRunning && !jobMasterCompleteFuture.isDone();
    }

    /** A submitted runner can be discarded by shutdownNow before its first instruction. */
    public void interrupt() {
        boolean release;
        synchronized (initialGrants) {
            isRunning = false;
            release = !starting;
        }
        jobMasterCompleteFuture.completeExceptionally(new InterruptedException());
        if (release) {
            releaseInitialGrants();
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
