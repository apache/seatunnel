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
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.config.MemberConfiguration;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.IndependentMemberStateStores;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.observability.RealtimeJobMetrics;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;
import org.apache.seatunnel.engine.server.rest.service.JobRestService;
import org.apache.seatunnel.engine.server.rpc.MemberRpcGateways;
import org.apache.seatunnel.engine.server.rpc.MemberRpcServices;
import org.apache.seatunnel.engine.server.rpc.TaskGroupQueryService;
import org.apache.seatunnel.engine.server.service.jar.JobConnectorPackages;
import org.apache.seatunnel.engine.server.service.slot.WorkerSlots;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.ThreadPoolStatus;

import org.apache.hadoop.fs.FileSystem;

import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.sql.DriverManager;
import java.util.Map;
import java.util.concurrent.CompletionStage;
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
    @Getter private MemberRpcGateways memberGateways;
    @Getter private volatile MemberRpcServices rpcServices;
    private volatile boolean rpcReady;
    @Getter private volatile ZetaClusterBackend clusterBackend;

    private volatile WorkerSlots slotService;
    @Getter private WorkerTaskExecutor taskExecutionService;
    private ClusterRegistration taskMetricsRegistration;
    @Getter private ClassLoaderService classLoaderService;
    private JobDispatcher coordinatorService;
    @Getter private CheckpointService checkpointService;
    @Getter private volatile CheckpointMonitorService checkpointMonitorService;
    @Getter private ScheduledExecutorService monitorService;
    @Getter private volatile RealtimeJobMetrics realtimeMetricsService;
    private volatile JettyHttpServer jettyService;
    @Getter private TaskLogManagerService taskLogManagerService;

    @Getter private final MemberConfiguration seaTunnelConfig;
    @Getter private final ResourceManagerDeployment resourceManagerDeployment;

    @Getter private volatile boolean isRunning = true;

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
        this.memberBindings = MemberBindings.open(engineConfig.getClusterBackend(), this);
        this.clusterBackend = memberBindings.clusterBackend();
        try {
            this.rpcServices = MemberRpcServices.open(this, engineConfig);
            this.memberGateways =
                    engineConfig.usesNativeMemberServices()
                            ? memberBindings.nativeGateways(rpcServices)
                            : rpcServices;
            startServices(engineConfig);
            rpcReady = true;
        } catch (RuntimeException | Error failure) {
            try {
                shutdown(true);
            } catch (RuntimeException | Error cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private void startServices(EngineConfig engineConfig) {
        EngineStateStores stateStores =
                engineConfig.usesNativeMemberServices()
                        ? memberBindings.stateStores(engineConfig.getJobMetricsPartitionCount())
                        : IndependentMemberStateStores.open(
                                engineConfig,
                                clusterBackend,
                                rpcServices.commands().workerErrorCounters());
        if (!engineConfig.getStoreBackend().equals(stateStores.backendIdentifier())) {
            stateStores.close();
            throw new IllegalStateException(
                    "State store does not match configured provider "
                            + engineConfig.getStoreBackend());
        }
        this.engineContext =
                SeaTunnelEngineContext.builder(stateStores).memberBindings(memberBindings).build();
        JobRestService.retainRunningJobDagJsonCache();

        classLoaderService =
                memberBindings.classLoaderService(engineConfig.isClassloaderCacheMode());

        eventService = new EventService(memberGateways.eventReporter());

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
            jettyService.createJettyServer(
                    engineConfig.usesNativeMemberServices()
                            ? memberBindings.restServices()
                            : rpcServices
                                    .observability()
                                    .routeOwnerReads(memberBindings.restServices()));
        }

        // a trick way to fix StatisticsDataReferenceCleaner thread class loader leak.
        // see https://issues.apache.org/jira/browse/HADOOP-19049
        FileSystem.Statistics statistics = new FileSystem.Statistics("SeaTunnel");
    }

    /** Returns the metrics held by the active coordinator for one task. */
    public SeaTunnelMetricsContext readLocalTaskMetrics(TaskLocation task) {
        if (!isMasterNode()) {
            throw new IllegalStateException("Task metrics must be read from the coordinator");
        }
        return engineContext.getStateStores().metricsSnapshotStore().get(task);
    }

    /** Returns the identifier of the single store serving this member's control state. */
    public String stateStoreBackendIdentifier() {
        return engineContext.getStateStores().backendIdentifier();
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
        checkpointMonitorService = new CheckpointMonitorService(engineContext, monitorHistorySize);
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
        synchronized (this) {
            if (!isRunning) {
                return;
            }
            isRunning = false;
        }
        try {
            if (engineContext != null) {
                try {
                    stopServices();
                } finally {
                    JobRestService.releaseRunningJobDagJsonCache();
                    engineContext.close();
                }
            }
        } finally {
            closeMemberTransport();
        }
    }

    /** Dispatches a frame after the carrier authenticated the sender. */
    public CompletionStage<byte[]> handleMemberRpc(byte[] frame) throws Exception {
        MemberRpcServices receiver = rpcServices;
        if (!rpcReady || receiver == null || !isRunning) {
            throw new IllegalStateException("Member RPC service is not running");
        }
        return receiver.handle(frame);
    }

    private void closeMemberTransport() {
        try {
            MemberRpcServices services = rpcServices;
            rpcServices = null;
            if (services != null) {
                services.close();
            }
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
    }

    /** Notifies the active coordinator that a worker left the membership view. */
    public void memberRemoved(MemberEndpoint removed) {
        if (!isRunning || coordinatorService == null) {
            return;
        }
        try {
            // A coordinator can lose ownership while its recovery is completing.
            if (clusterBackend.isLocalCoordinator()
                    && waitForCoordinatorActivation()
                    && isRunning
                    && clusterBackend.isLocalCoordinator()) {
                coordinatorService.memberRemoved(removed);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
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
        if (isMasterNode()) {
            try {
                if (waitForCoordinatorActivation()) {
                    return coordinatorService;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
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

    // The elected member may still be recovering. Membership notifications share the short
    // activation window with RPC callers, but only the latter need a retryable response.
    private boolean waitForCoordinatorActivation() throws InterruptedException {
        int attempts = 3;
        while (isRunning
                && attempts-- > 0
                && !coordinatorService.isCoordinatorActive()
                && isMasterNode()) {
            log.warn("Waiting for the elected coordinator to finish initialization");
            Thread.sleep(500);
        }
        return coordinatorService.isCoordinatorActive();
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
        if (!seaTunnelConfig.getEngineConfig().usesNativeMemberServices()
                && !clusterBackend.isLocalCoordinator()) {
            return rpcServices.commands().coordinatorTaskIsEnded(taskGroupLocation);
        }
        return TaskGroupQueryService.isEnded(this, taskGroupLocation);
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
