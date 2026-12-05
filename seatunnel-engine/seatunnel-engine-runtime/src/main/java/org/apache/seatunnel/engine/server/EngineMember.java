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

import org.apache.seatunnel.api.metadata.MetadataProviderManager;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.engine.cluster.ClusterRegistration;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.CoordinatorTaskMetricsStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.observability.RealtimeJobMetrics;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;
import org.apache.seatunnel.engine.server.rest.service.BaseService;
import org.apache.seatunnel.engine.server.service.jar.JobConnectorPackages;
import org.apache.seatunnel.engine.server.service.slot.WorkerSlots;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ThreadPoolStatus;
import org.apache.seatunnel.engine.store.CheckpointOverviewStoreProvider;
import org.apache.seatunnel.engine.store.CoordinatorStoreProvider;
import org.apache.seatunnel.engine.store.TaskMetricsStore;
import org.apache.seatunnel.engine.store.TaskMetricsStoreProvider;

import org.apache.hadoop.fs.FileSystem;

import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.DriverManager;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Slf4j
/**
 * Owns the worker and coordinator services for one engine member. The selected cluster provider
 * binds its local transport before either role starts. Leadership changes release the previous
 * coordinator's services and checkpoint monitoring state.
 */
public class EngineMember {

    static {
        // Load DriverManager first to avoid deadlock between DriverManager's
        // static initialization block and specific driver class's static
        // initialization block when two different driver classes are loading
        // concurrently using Class.forName while DriverManager is uninitialized
        // before.
        //
        // This could happen in JDK 8 but not above as driver loading has been
        // moved out of DriverManager's static initialization block since JDK 9.
        DriverManager.getDrivers();
    }

    /** Pause between two checks whether the coordinator service became active. */
    private static final long COORDINATOR_ACTIVATION_POLL_MILLIS = 200L;

    public static final String SERVICE_NAME = "st:impl:seaTunnelServer";

    @Getter private SeaTunnelEngineContext engineContext;
    @Getter private MemberBindings memberBindings;
    @Getter private volatile ZetaClusterBackend clusterBackend;

    private volatile WorkerSlots slotService;
    @Getter private WorkerTaskExecutor taskExecutionService;
    private ClusterRegistration taskMetricsRegistration;
    @Getter private ClassLoaderService classLoaderService;
    private JobDispatcher coordinatorService;
    @Getter private CheckpointService checkpointService;
    @Getter private volatile CheckpointMonitorService checkpointMonitorService;
    private Path localCheckpointOverviewDirectory;
    private CheckpointOverviewStoreProvider localCheckpointOverviewProvider;
    private volatile CheckpointOverviewStateStore localCheckpointOverview;
    private Path localTaskMetricsDirectory;
    private TaskMetricsStoreProvider localTaskMetricsProvider;
    private volatile TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext> localTaskMetrics;
    @Getter private ScheduledExecutorService monitorService;
    @Getter private volatile RealtimeJobMetrics realtimeMetricsService;
    private volatile JettyHttpServer jettyService;
    @Getter private TaskLogManagerService taskLogManagerService;

    @Getter private final MemberConfiguration seaTunnelConfig;
    @Getter private final ResourceManagerDeployment resourceManagerDeployment;

    private volatile boolean isRunning = true;

    @Getter private EventService eventService;

    /**
     * Constructs an uninitialized server.
     *
     * @param seaTunnelConfig Engine and cluster configuration retained for initialization
     */
    public EngineMember(@NonNull MemberConfiguration seaTunnelConfig) {
        this(seaTunnelConfig, new ResourceManagerDeployment());
    }

    public EngineMember(
            @NonNull MemberConfiguration seaTunnelConfig,
            @NonNull ResourceManagerDeployment resourceManagerDeployment) {
        this.seaTunnelConfig = seaTunnelConfig;
        this.resourceManagerDeployment = resourceManagerDeployment;
    }

    /** Lazy load for Slot Service */
    public WorkerSlots getSlotService() {
        // If the node is master node, the slot service is not needed.
        if (EngineConfig.ClusterRole.MASTER.ordinal()
                == seaTunnelConfig.getEngineConfig().getClusterRole().ordinal()) {
            return null;
        }

        if (slotService == null) {
            synchronized (this) {
                if (slotService == null) {
                    WorkerSlots service =
                            memberBindings.slotService(
                                    taskExecutionService,
                                    seaTunnelConfig.getEngineConfig().getSlotServiceConfig());
                    service.init();
                    slotService = service;
                }
            }
        }
        return slotService;
    }

    /**
     * Binds the configured local member and starts the services for its role. The provider calls
     * this after its node is available and before it accepts deployments.
     */
    public void startMember() {
        EngineConfig engineConfig = seaTunnelConfig.getEngineConfig();
        engineConfig.validateBackends();
        this.memberBindings = MemberBindings.open(engineConfig.memberTransport(), this);
        this.clusterBackend = memberBindings.clusterBackend();
        try {
            startServices(engineConfig);
        } catch (RuntimeException | Error failure) {
            clusterBackend.close();
            throw failure;
        }
    }

    private void startServices(EngineConfig engineConfig) {
        BaseService.retainRunningJobDagJsonCache();
        if (!memberBindings.distributedStoreBackend().equals(engineConfig.getStoreBackend())) {
            localCheckpointOverviewProvider =
                    findStoreProvider(
                            CheckpointOverviewStoreProvider.class, engineConfig.getStoreBackend());
            localCheckpointOverviewDirectory =
                    storeDirectory(localCheckpointOverviewProvider, "checkpoint-overview-v1");
        }
        MetricsSnapshotStateStore coordinatorTaskMetrics = null;
        if (!memberBindings
                .distributedStoreBackend()
                .equals(engineConfig.getTaskMetricsBackend())) {
            localTaskMetricsProvider =
                    findStoreProvider(
                            TaskMetricsStoreProvider.class, engineConfig.getTaskMetricsBackend());
            localTaskMetricsDirectory = storeDirectory(localTaskMetricsProvider, "task-metrics-v1");
            coordinatorTaskMetrics =
                    new CoordinatorTaskMetricsStore(
                            () -> localTaskMetrics,
                            memberBindings.workerTaskGateway()::readCoordinatorTaskMetrics);
        }
        EngineStateStores stateStores =
                memberBindings.stateStores(
                        engineConfig.getJobMetricsPartitionCount(),
                        usesLocalCheckpointOverview() ? () -> localCheckpointOverview : null,
                        coordinatorTaskMetrics);
        this.engineContext =
                SeaTunnelEngineContext.builder(stateStores).memberBindings(memberBindings).build();

        classLoaderService =
                memberBindings.classLoaderService(engineConfig.isClassloaderCacheMode());

        eventService = new EventService(memberBindings.eventReporter());

        if (EngineConfig.ClusterRole.MASTER_AND_WORKER.ordinal()
                == seaTunnelConfig.getEngineConfig().getClusterRole().ordinal()) {
            startWorker();
            startMaster();

        } else if (EngineConfig.ClusterRole.WORKER.ordinal()
                == seaTunnelConfig.getEngineConfig().getClusterRole().ordinal()) {
            startWorker();
        } else {
            startMaster();
        }

        // task log manager service
        if (seaTunnelConfig.getEngineConfig().getTelemetryConfig() != null
                && seaTunnelConfig.getEngineConfig().getTelemetryConfig().getLogs() != null
                && seaTunnelConfig.getEngineConfig().getTelemetryConfig().getLogs().isEnabled()) {
            taskLogManagerService =
                    new TaskLogManagerService(
                            seaTunnelConfig.getEngineConfig().getTelemetryConfig().getLogs());
            taskLogManagerService.initClean();
        }

        // Start Jetty server
        if (seaTunnelConfig.getEngineConfig().getHttpConfig().isEnabled()
                || seaTunnelConfig.getEngineConfig().getHttpConfig().isEnableHttps()) {
            jettyService = new JettyHttpServer(seaTunnelConfig.getEngineConfig().getHttpConfig());
            jettyService.createJettyServer(memberBindings.restServices());
        }

        // a trick way to fix StatisticsDataReferenceCleaner thread class loader leak.
        // see https://issues.apache.org/jira/browse/HADOOP-19049
        FileSystem.Statistics statistics = new FileSystem.Statistics("SeaTunnel");
    }

    private Path storeDirectory(CoordinatorStoreProvider provider, String role) {
        String identity = memberBindings.storageIdentity();
        String member =
                UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8)).toString();
        return Paths.get(
                seaTunnelConfig.getEngineConfig().getRocksdbDir(),
                provider.identifier(),
                member,
                role);
    }

    private static <P extends CoordinatorStoreProvider> P findStoreProvider(
            Class<P> type, String backend) {
        for (P provider : ServiceLoader.load(type, EngineMember.class.getClassLoader())) {
            if (backend.equals(provider.identifier())) {
                return provider;
            }
        }
        throw new IllegalStateException(
                "Missing " + type.getSimpleName() + " for backend " + backend);
    }

    /**
     * Reads only this coordinator term. A stale request must not forward itself to another node.
     */
    public SeaTunnelMetricsContext readLocalTaskMetrics(TaskLocation task) {
        TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext> store = localTaskMetrics;
        if (store == null) {
            throw new IllegalStateException(
                    "This member does not own the coordinator's task metrics");
        }
        return store.get(task);
    }

    public String taskMetricsBackendIdentifier() {
        return seaTunnelConfig.getEngineConfig().getTaskMetricsBackend();
    }

    /** Identifier of the provider actually serving checkpoint overview queries. */
    public String checkpointOverviewBackendIdentifier() {
        return localCheckpointOverviewProvider == null
                ? engineContext.getStateStores().backendIdentifier()
                : localCheckpointOverviewProvider.identifier();
    }

    /** Whether the checkpoint monitoring view is local to the active coordinator. */
    public boolean usesLocalCheckpointOverview() {
        return localCheckpointOverviewDirectory != null;
    }

    synchronized void acquireCoordinatorStores() {
        releaseCoordinatorStores();
        UUID term = UUID.randomUUID();
        if (localTaskMetricsProvider != null) {
            localTaskMetrics =
                    localTaskMetricsProvider.open(
                            localTaskMetricsDirectory,
                            term,
                            TaskLocation::getTaskGroupLocation,
                            TaskLocation::getTaskID);
        }
        if (usesLocalCheckpointOverview()) {
            localCheckpointOverview =
                    localCheckpointOverviewProvider.open(localCheckpointOverviewDirectory, term);
            checkpointMonitorService =
                    new CheckpointMonitorService(
                            localCheckpointOverview,
                            seaTunnelConfig
                                    .getEngineConfig()
                                    .getCheckpointConfig()
                                    .getMonitorHistorySize());
        }
    }

    synchronized void releaseCoordinatorStores() {
        TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext> metrics = localTaskMetrics;
        localTaskMetrics = null;
        if (metrics != null) {
            metrics.close();
        }
        if (localCheckpointOverview != null) {
            checkpointMonitorService = null;
            localCheckpointOverview.close();
            localCheckpointOverview = null;
        }
    }

    private void startMaster() {
        checkpointService =
                new CheckpointService(seaTunnelConfig.getEngineConfig().getCheckpointConfig());
        int monitorHistorySize =
                seaTunnelConfig.getEngineConfig().getCheckpointConfig().getMonitorHistorySize();
        if (monitorHistorySize
                > ServerConfigOptions.MasterServerConfigOptions
                        .CHECKPOINT_MONITOR_HISTORY_SIZE_WARN_THRESHOLD) {
            // Legal but worth saying out loud: every checkpoint event rewrites
            // the whole checkpoint overview entry in the store, so a large
            // window is paid on every trigger and acknowledgement rather than
            // once. Logged here, at the only place the value is read, so the
            // line appears in the master log next to the rest of startup.
            log.warn(
                    "seatunnel.engine.checkpoint.monitor-history-size is set to {}, above the "
                            + "recommended {}. The checkpoint overview is rewritten in full on "
                            + "every checkpoint event, so a window this large costs master CPU, "
                            + "network and backup traffic proportional to history size x running "
                            + "pipelines. Lower it unless you need that much history.",
                    monitorHistorySize,
                    ServerConfigOptions.MasterServerConfigOptions
                            .CHECKPOINT_MONITOR_HISTORY_SIZE_WARN_THRESHOLD);
        }
        if (!usesLocalCheckpointOverview()) {
            checkpointMonitorService =
                    new CheckpointMonitorService(engineContext, monitorHistorySize);
        }
        monitorService = Executors.newSingleThreadScheduledExecutor();
        coordinatorService = memberBindings.coordinatorService(this);
        monitorService.scheduleAtFixedRate(
                this::printExecutionInfo,
                0,
                seaTunnelConfig.getEngineConfig().getPrintExecutionInfoInterval(),
                TimeUnit.SECONDS);
    }

    private void startWorker() {
        taskExecutionService = memberBindings.taskExecutionService(this);
        taskMetricsRegistration =
                clusterBackend.registerMetrics(taskExecutionService::collectMetrics);
        taskExecutionService.start();
        getSlotService();
    }

    /** Stops the services started by this member and releases their local resources. */
    public void shutdown(boolean terminate) {
        isRunning = false;
        try {
            stopServices();
        } finally {
            if (clusterBackend != null) {
                clusterBackend.close();
            }
        }
    }

    private void stopServices() {
        if (jettyService != null) {
            jettyService.shutdownJettyServer();
        }
        BaseService.releaseRunningJobDagJsonCache();
        if (taskMetricsRegistration != null) {
            taskMetricsRegistration.close();
        }
        if (taskExecutionService != null) {
            taskExecutionService.shutdown();
        }
        if (classLoaderService != null) {
            classLoaderService.close();
        }
        if (monitorService != null) {
            monitorService.shutdownNow();
        }
        if (slotService != null) {
            slotService.close();
        }
        if (coordinatorService != null) {
            coordinatorService.shutdown();
        }
        stopRealtimeMetricsService();

        if (eventService != null) {
            eventService.shutdownNow();
        }

        MetadataProviderManager.closeProviders();
        releaseCoordinatorStores();
        if (engineContext != null) {
            engineContext.close();
        }
    }

    /** Notifies the active coordinator that a worker left the membership view. */
    public void memberRemoved(MemberEndpoint removed) {
        try {
            if (isMasterNode()) {
                getCoordinatorService().memberRemoved(removed);
            }
        } catch (EngineOperationException e) {
            log.error("Error handling departed member {}", removed, e);
        }
    }

    /** Used for debugging on call */
    public String printMessage(String message) {
        log.info("{}:{}", clusterBackend.localEndpoint(), message);
        return message;
    }

    public JobDispatcher getCoordinatorService() {
        int retryCount = 0;
        if (isMasterNode()) {
            int maxRetry = 3;
            int retryPause = 500;
            while (isRunning
                    && retryCount < maxRetry
                    && !coordinatorService.isCoordinatorActive()
                    && isMasterNode()) {
                try {
                    log.warn("This is master node, waiting the coordinator service init finished");
                    Thread.sleep(retryPause);
                    retryCount++;
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            if (coordinatorService.isCoordinatorActive()) {
                return coordinatorService;
            }

            if (!isMasterNode()) {
                throw new EngineOperationException("This is not a master node now.");
            }
            // Return retryable exception to retry from the worker node, because the coordinator is
            // not ready yet. By this way, we can release the operation thread and retry later.
            throw clusterBackend.coordinatorUnavailable(
                    "Can not get coordinator service from an active master node.");
        } else {
            throw new EngineOperationException(
                    "Please don't get coordinator service from an inactive master node");
        }
    }

    /**
     * Waits until this member's coordinator service has finished initialization.
     *
     * <p>{@link #getCoordinatorService()} only tolerates a short activation window because its
     * cluster-mode callers retry on a higher level. Callers that cannot retry, such as the
     * application master that runs exactly one job, wait with their own startup budget instead.
     *
     * @param timeoutMillis budget for the coordinator service to become active
     * @return the active coordinator service
     * @throws RuntimeException the backend's retryable failure if the budget expires before
     *     activation
     * @throws EngineOperationException if this member stopped being the master
     * @throws InterruptedException if the wait is interrupted
     */
    public JobDispatcher awaitCoordinatorService(long timeoutMillis) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (true) {
            if (!isMasterNode()) {
                throw new EngineOperationException("This is not a master node now.");
            }
            if (isCoordinatorActive()) {
                return coordinatorService;
            }
            if (System.nanoTime() >= deadline) {
                throw clusterBackend.coordinatorUnavailable(
                        "Can not get coordinator service from an active master node.");
            }
            Thread.sleep(COORDINATOR_ACTIVATION_POLL_MILLIS);
        }
    }

    synchronized void startRealtimeMetricsService(JobDispatcher activeCoordinatorService) {
        if (realtimeMetricsService != null) {
            return;
        }
        realtimeMetricsService = memberBindings.realtimeMetricsService(activeCoordinatorService);
        realtimeMetricsService.start();
    }

    synchronized void stopRealtimeMetricsService() {
        if (realtimeMetricsService != null) {
            realtimeMetricsService.shutdown();
            realtimeMetricsService = null;
        }
    }

    /**
     * return whether task is end
     *
     * @param taskGroupLocation taskGroupLocation
     */
    public boolean taskIsEnded(@NonNull TaskGroupLocation taskGroupLocation) {
        Object taskState = engineContext.getStateStores().jobStateStore().get(taskGroupLocation);
        return taskState != null && ((ExecutionState) taskState).isEndState();
    }

    public boolean isMasterNode() {
        // must retry until the cluster have master node
        try {
            return Boolean.TRUE.equals(
                    RetryUtils.retryWithException(
                            () -> clusterBackend.isLocalCoordinator(),
                            new RetryUtils.RetryMaterial(
                                    EngineConfig.OPERATION_RETRY_TIME,
                                    true,
                                    exception ->
                                            isRunning && exception instanceof NullPointerException,
                                    EngineConfig.OPERATION_RETRY_SLEEP)));
        } catch (InterruptedException e) {
            log.info("master node check interrupted");
            return false;
        } catch (Exception e) {
            throw new EngineOperationException("cluster have no master node", e);
        }
    }

    private void printExecutionInfo() {
        coordinatorService.printExecutionInfo();
        if (coordinatorService.isCoordinatorActive() && this.isMasterNode()) {
            coordinatorService.printJobDetailInfo();
        }
    }

    public void updateMetrics(Map<TaskLocation, SeaTunnelMetricsContext> localMap) {
        MetricsSnapshotStateStore metricsSnapshotStateStore =
                engineContext.getStateStores().metricsSnapshotStore();
        metricsSnapshotStateStore.merge(localMap);
    }

    public void removeMetrics(PipelineLocation pipelineLocation) {
        MetricsSnapshotStateStore metricsSnapshotStateStore =
                engineContext.getStateStores().metricsSnapshotStore();
        metricsSnapshotStateStore.removePipeline(pipelineLocation);
    }

    public boolean isCoordinatorActive() {
        return coordinatorService.isCoordinatorActive();
    }

    /** Returns this member's bound HTTP port, or the configured port before Jetty is available. */
    public int getHttpPort() {
        JettyHttpServer service = jettyService;
        return service == null
                ? seaTunnelConfig.getEngineConfig().getHttpConfig().getPort()
                : service.getHttpPort();
    }

    public JobConnectorPackages getConnectorPackageService() {
        return getCoordinatorService().getConnectorPackageService();
    }

    public ThreadPoolStatus getThreadPoolStatusMetrics() {
        return coordinatorService.getThreadPoolStatusMetrics();
    }
}
