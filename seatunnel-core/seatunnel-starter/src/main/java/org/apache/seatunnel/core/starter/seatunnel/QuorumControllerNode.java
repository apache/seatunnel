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

package org.apache.seatunnel.core.starter.seatunnel;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.engine.cluster.event.EventBufferFactory;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.core.job.EngineJobPayloadSerializer;
import org.apache.seatunnel.engine.server.CheckpointService;
import org.apache.seatunnel.engine.server.CoordinatorHost;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.EngineRpcTarget;
import org.apache.seatunnel.engine.server.SeaTunnelHealthMonitor;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.inmemory.InMemoryEngineStateStores;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.event.JobEventProcessor;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.metrics.TaskMetricsSource;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.BooleanSupplier;

/**
 * Node surface of one quorum controller.
 *
 * <p>A controller runs no tasks, but it is where the worker reports land: metrics snapshots go into
 * its in-memory state stores, and job events go through its event processor. It also hosts the job
 * coordinator: the coordinator is assembled on the controller's {@link CoordinatorHost} surface, so
 * it can schedule and check-point jobs without a Hazelcast member.
 *
 * <p>The coordinator itself decides when it is active by asking {@link #isMasterNode()}, which here
 * answers whether this controller currently leads the Raft group.
 *
 * <p>This class is owned by {@link SeaTunnelQuorumController}; callers outside it only receive the
 * node to inspect a controller they started.
 */
@Experimental
public final class QuorumControllerNode implements EngineRpcTarget, CoordinatorHost, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(QuorumControllerNode.class);

    private final String nodeId;
    private final SeaTunnelConfig seaTunnelConfig;
    private final SeaTunnelEngineContext engineContext;
    private final EventProcessor eventProcessor;
    private final ClassLoaderService classLoaderService;
    private final CheckpointService checkpointService;
    private final CheckpointMonitorService checkpointMonitorService;
    private final ScheduledExecutorService monitorService;
    private final BooleanSupplier coordinatorRole;
    private final TaskPayloadSerializer taskPayloadSerializer = new EngineJobPayloadSerializer();
    private final TaskMetricsSource taskMetricsSource = new NoPullTaskMetrics();

    private volatile CoordinatorService coordinatorService;
    private volatile int httpPort = -1;
    private volatile boolean running = true;

    private QuorumControllerNode(
            String nodeId,
            SeaTunnelConfig seaTunnelConfig,
            SeaTunnelEngineContext engineContext,
            EventProcessor eventProcessor,
            BooleanSupplier coordinatorRole) {
        this.nodeId = nodeId;
        this.seaTunnelConfig = seaTunnelConfig;
        this.engineContext = engineContext;
        this.eventProcessor = eventProcessor;
        this.coordinatorRole = coordinatorRole;
        this.classLoaderService =
                new DefaultClassLoaderService(
                        seaTunnelConfig.getEngineConfig().isClassloaderCacheMode(), null);
        this.checkpointService =
                new CheckpointService(seaTunnelConfig.getEngineConfig().getCheckpointConfig());
        this.checkpointMonitorService =
                CheckpointMonitorService.create(
                        engineContext, seaTunnelConfig.getEngineConfig().getCheckpointConfig());
        this.monitorService =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable,
                                            "seatunnel-quorum-controller-monitor-" + nodeId);
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    /**
     * Creates the controller node with the event handlers of the process.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @return the node, owned by the caller
     */
    public static QuorumControllerNode create(SeaTunnelConfig seaTunnelConfig) {
        return create(
                seaTunnelConfig,
                new JobEventProcessor(
                        EventProcessor.loadEventHandlers(
                                Thread.currentThread().getContextClassLoader())));
    }

    /**
     * Creates the controller node with a given event processor.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @param eventProcessor processor that dispatches the job events workers report
     * @return the node, owned by the caller
     */
    static QuorumControllerNode create(
            SeaTunnelConfig seaTunnelConfig, EventProcessor eventProcessor) {
        return create(seaTunnelConfig, eventProcessor, () -> false);
    }

    /**
     * Creates the controller node with an explicit coordinator-role predicate.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @param eventProcessor processor that dispatches the job events workers report
     * @param coordinatorRole answers whether this controller currently leads the metadata group
     * @return the node, owned by the caller
     */
    static QuorumControllerNode create(
            SeaTunnelConfig seaTunnelConfig,
            EventProcessor eventProcessor,
            BooleanSupplier coordinatorRole) {
        Objects.requireNonNull(eventProcessor, "eventProcessor");
        Objects.requireNonNull(coordinatorRole, "coordinatorRole");
        String configuredNodeId = seaTunnelConfig.getEngineConfig().getClusterConfig().getNodeId();
        String nodeId =
                configuredNodeId == null || configuredNodeId.trim().isEmpty()
                        ? "controller"
                        : configuredNodeId.trim();
        return new QuorumControllerNode(
                nodeId,
                seaTunnelConfig,
                SeaTunnelEngineContext.builder(new InMemoryEngineStateStores()).build(),
                eventProcessor,
                coordinatorRole);
    }

    /**
     * Attaches the job coordinator this controller hosts.
     *
     * <p>The coordinator needs the node surface, so it is created after the node and attached
     * before the node starts serving requests.
     *
     * @param coordinatorService coordinator of this controller
     */
    void attachCoordinatorService(CoordinatorService coordinatorService) {
        this.coordinatorService = Objects.requireNonNull(coordinatorService, "coordinatorService");
    }

    /** @return node id this controller reports in its configuration */
    public String getNodeId() {
        return nodeId;
    }

    @Override
    public SeaTunnelEngineContext getEngineContext() {
        return engineContext;
    }

    @Override
    public TaskExecutionService getTaskExecutionService() {
        // A controller does not run data-plane tasks; its task RPC surface is not registered.
        return null;
    }

    @Override
    public CoordinatorService getCoordinatorService() {
        CoordinatorService service = coordinatorService;
        if (service == null) {
            throw new ClusterUnavailableException(
                    "This is a quorum controller whose job coordinator has not been assembled; job "
                            + "scheduling, checkpoint coordination and job APIs are unavailable on "
                            + "this node");
        }
        return service;
    }

    @Override
    public EventProcessor getEventProcessor() {
        return eventProcessor;
    }

    @Override
    public SlotService getSlotService() {
        // A controller owns no slots.
        return null;
    }

    @Override
    public TaskMetricsSource getTaskMetricsSource() {
        return taskMetricsSource;
    }

    @Override
    public TaskLogManagerService getTaskLogManagerService() {
        // Task logging is a data-plane feature; the controller has no log manager.
        return null;
    }

    @Override
    public SeaTunnelHealthMonitor getSeaTunnelHealthMonitor() {
        throw new ClusterUnavailableException(
                "This is a quorum controller and it does not expose engine health metrics yet");
    }

    @Override
    public boolean taskIsEnded(TaskGroupLocation taskGroupLocation) {
        // No task of any group runs on a controller.
        return false;
    }

    @Override
    public void updateMetrics(Map<TaskLocation, SeaTunnelMetricsContext> localMap) {
        // A task can report once more while the controller is stopping; the store is already
        // closed then, and the snapshot would be discarded anyway.
        if (running) {
            engineContext.getStateStores().metricsSnapshotStore().merge(localMap);
        }
    }

    @Override
    public void removeMetrics(PipelineLocation pipelineLocation) {
        if (running) {
            engineContext.getStateStores().metricsSnapshotStore().removePipeline(pipelineLocation);
        }
    }

    @Override
    public String printMessage(String message) {
        LOG.info("{}:{}", nodeId, message);
        return message;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getHttpPort() {
        return httpPort;
    }

    /**
     * Records the port the controller's REST endpoint bound.
     *
     * @param httpPort bound port, or a non-positive value when REST is disabled
     */
    void setHttpPort(int httpPort) {
        this.httpPort = httpPort;
    }

    @Override
    public ClassLoaderService getClassLoaderService() {
        return classLoaderService;
    }

    @Override
    public CheckpointService getCheckpointService() {
        return checkpointService;
    }

    @Override
    public CheckpointMonitorService getCheckpointMonitorService() {
        return checkpointMonitorService;
    }

    @Override
    public ScheduledExecutorService getMonitorService() {
        return monitorService;
    }

    @Override
    public EventBufferFactory getEventBufferFactory() {
        // Event buffers are a data-plane feature; the controller dispatches events inline.
        return null;
    }

    @Override
    public boolean isMasterNode() {
        return coordinatorRole.getAsBoolean();
    }

    @Override
    public void startRealtimeMetricsService(CoordinatorService activeCoordinatorService) {
        // Workers push their metric snapshots to the controller; there is no registry to poll.
    }

    @Override
    public void stopRealtimeMetricsService() {
        // Nothing was started.
    }

    @Override
    public TaskPayloadSerializer getTaskPayloadSerializer() {
        return taskPayloadSerializer;
    }

    @Override
    public ConnectorPackageService getConnectorPackageService() {
        CoordinatorService service = coordinatorService;
        return service == null ? null : service.getConnectorPackageService();
    }

    @Override
    public void close() {
        running = false;
        CoordinatorService service = coordinatorService;
        if (service != null) {
            try {
                service.shutdown();
            } catch (Exception e) {
                LOG.warn("Failed to close the coordinator of controller {}", nodeId, e);
            }
        }
        monitorService.shutdownNow();
        try {
            eventProcessor.close();
        } catch (Exception e) {
            LOG.warn("Failed to close the event processor of controller {}", nodeId, e);
        }
        classLoaderService.close();
        engineContext.close();
    }

    /**
     * Metrics source of a controller.
     *
     * <p>The controller holds the snapshots workers push, but it has no pull-based collect path
     * yet. Failing loudly keeps a caller from mistaking an empty blob for "nothing to report".
     */
    private static final class NoPullTaskMetrics implements TaskMetricsSource {

        private static final String MESSAGE =
                "The quorum controller receives metric snapshots from workers but does not answer "
                        + "pull-based task metric requests yet; read the snapshots from its state "
                        + "stores instead";

        @Override
        public RawJobMetrics collectJobMetrics(
                Set<Long> runningJobIds, String[] metricNamePrefixes) {
            throw new ClusterUnavailableException(MESSAGE);
        }

        @Override
        public RawJobMetrics collectTaskGroupMetrics(List<TaskGroupLocation> taskGroupLocations) {
            throw new ClusterUnavailableException(MESSAGE);
        }
    }
}
