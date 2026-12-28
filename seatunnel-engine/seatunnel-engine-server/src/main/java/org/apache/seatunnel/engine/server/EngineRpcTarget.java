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

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.metrics.TaskMetricsSource;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.telemetry.log.TaskLogManagerService;

import java.util.Map;

/**
 * Node surface the engine RPC handlers need.
 *
 * <p>The handlers were written against the Hazelcast-backed {@link SeaTunnelServer}, but they only
 * ask it for the services of the node they run on. Naming that set here lets a node assembled
 * without Hazelcast serve the same handlers. {@link SeaTunnelServer} is the Hazelcast
 * implementation; the quorum worker assembles its own.
 *
 * <p>A worker-only node has no coordinator, so {@link #getCoordinatorService()} may return {@code
 * null} there. Handlers that serve coordinator-only methods are not registered on such a node.
 */
@Experimental
public interface EngineRpcTarget {

    /** @return shared engine context of this node */
    SeaTunnelEngineContext getEngineContext();

    /** @return task execution service of this node */
    TaskExecutionService getTaskExecutionService();

    /** @return coordinator service, or {@code null} when this node is not a master */
    CoordinatorService getCoordinatorService();

    /**
     * Returns the checkpoint service of this node.
     *
     * <p>Checkpointing is coordinated by the master, so a worker returns {@code null} and the
     * coordinator handlers that read checkpoints are only registered on a master.
     *
     * @return checkpoint service, or {@code null} when this node does not coordinate checkpoints
     */
    CheckpointService getCheckpointService();

    /**
     * Returns the checkpoint monitor of this node.
     *
     * @return checkpoint monitor, or {@code null} when this node does not coordinate checkpoints
     */
    CheckpointMonitorService getCheckpointMonitorService();

    /**
     * Returns the processor that dispatches the job events workers report.
     *
     * <p>Reporting is a coordinator duty: a worker forwards its events to the coordinator instead
     * of processing them itself, so only a node that owns a coordinator returns one here.
     *
     * @return event processor of this node's coordinator, or {@code null} when this node has no
     *     coordinator
     */
    EventProcessor getEventProcessor();

    /** @return slot service, or {@code null} when this node is master only */
    SlotService getSlotService();

    /** @return source of the metrics this node can report */
    TaskMetricsSource getTaskMetricsSource();

    /** @return task log manager, or {@code null} when task logging is disabled */
    TaskLogManagerService getTaskLogManagerService();

    /** @return health monitor of this node, or {@code null} before it is created */
    SeaTunnelHealthMonitor getSeaTunnelHealthMonitor();

    /**
     * Answers whether every task group of a pipeline has reached a terminal state.
     *
     * @param taskGroupLocation task group to inspect
     * @return {@code true} when no task of the group is still executing
     */
    boolean taskIsEnded(TaskGroupLocation taskGroupLocation);

    /**
     * Stores the metrics snapshots a worker reported.
     *
     * @param localMap metrics keyed by task location
     */
    void updateMetrics(Map<TaskLocation, SeaTunnelMetricsContext> localMap);

    /**
     * Formats a message with the node's identity, for logs and error responses.
     *
     * @param message message to format
     * @return formatted message
     */
    String printMessage(String message);

    /** @return whether this node still serves requests */
    boolean isRunning();

    /** @return HTTP port of this node, or {@code -1} when the REST service is disabled */
    int getHttpPort();

    /**
     * Returns the connector package store of this node.
     *
     * <p>Storing a jar is a coordinator duty: the coordinator keeps the file and sends it to the
     * workers that may run the job. A worker therefore returns {@code null}, and the upload handler
     * is only reachable on a node that coordinates.
     *
     * @return connector package service, or {@code null} when this node stores no jars
     */
    ConnectorPackageService getConnectorPackageService();
}
