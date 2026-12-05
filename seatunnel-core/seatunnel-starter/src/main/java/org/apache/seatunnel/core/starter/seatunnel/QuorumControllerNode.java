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
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.EngineRpcTarget;
import org.apache.seatunnel.engine.server.SeaTunnelHealthMonitor;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.inmemory.InMemoryEngineStateStores;
import org.apache.seatunnel.engine.server.event.JobEventProcessor;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.metrics.TaskMetricsSource;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Node surface of one quorum controller.
 *
 * <p>A controller runs no tasks, but it is where the worker reports land: metrics snapshots go into
 * its in-memory state stores, and job events go through its event processor. Naming that surface
 * here lets the controller serve the coordinator RPCs that workers need without starting Hazelcast.
 *
 * <p>The job coordinator itself is not assembled on this node yet. Methods that need it fail with a
 * control-plane error that says so, instead of a null pointer or a silently empty answer.
 *
 * <p>This class is owned by {@link SeaTunnelQuorumController}; callers outside it only receive the
 * node to inspect a controller they started.
 */
@Experimental
public final class QuorumControllerNode implements EngineRpcTarget, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(QuorumControllerNode.class);

    private final String nodeId;
    private final SeaTunnelEngineContext engineContext;
    private final EventProcessor eventProcessor;
    private final TaskMetricsSource taskMetricsSource = new NoPullTaskMetrics();

    private volatile boolean running = true;

    private QuorumControllerNode(
            String nodeId, SeaTunnelEngineContext engineContext, EventProcessor eventProcessor) {
        this.nodeId = nodeId;
        this.engineContext = engineContext;
        this.eventProcessor = eventProcessor;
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
        Objects.requireNonNull(eventProcessor, "eventProcessor");
        String configuredNodeId = seaTunnelConfig.getEngineConfig().getClusterConfig().getNodeId();
        String nodeId =
                configuredNodeId == null || configuredNodeId.trim().isEmpty()
                        ? "controller"
                        : configuredNodeId.trim();
        return new QuorumControllerNode(
                nodeId,
                SeaTunnelEngineContext.builder(new InMemoryEngineStateStores()).build(),
                eventProcessor);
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
        throw new ClusterUnavailableException(
                "This is a quorum controller and its job coordinator is not assembled yet; job "
                        + "scheduling, checkpoint coordination and job APIs are unavailable on this "
                        + "node");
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
        // The controller serves no REST endpoint on the quorum control plane yet.
        return -1;
    }

    @Override
    public void close() {
        running = false;
        try {
            eventProcessor.close();
        } catch (Exception e) {
            LOG.warn("Failed to close the event processor of controller {}", nodeId, e);
        }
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
