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
import org.apache.seatunnel.engine.cluster.event.EventBufferFactory;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;

import java.util.concurrent.ScheduledExecutorService;

/**
 * Node services a coordinator needs from the process hosting it.
 *
 * <p>The job coordinator and the job master were written against {@link SeaTunnelServer}, but they
 * only use it to reach the services of the node they run on. Naming that set here lets a
 * coordinator run on a process without Hazelcast: {@link SeaTunnelServer} implements it for a
 * Hazelcast member, and the quorum controller implements it for a controller process.
 *
 * <p>Optional services return {@code null} where the node genuinely does not provide them; the
 * callers already treat a missing checkpoint service or event buffer as "feature disabled".
 */
@Experimental
public interface CoordinatorHost {

    /** @return shared engine context of this node */
    SeaTunnelEngineContext getEngineContext();

    /** @return class loader service used to load connector jars */
    ClassLoaderService getClassLoaderService();

    /**
     * Returns the checkpoint service of this node.
     *
     * @return the service, or {@code null} when checkpointing is unavailable on this node
     */
    CheckpointService getCheckpointService();

    /**
     * Returns the checkpoint monitor of this node.
     *
     * @return the monitor, or {@code null} when checkpointing is unavailable on this node
     */
    CheckpointMonitorService getCheckpointMonitorService();

    /** @return scheduler used for monitoring and deferred cleanup */
    ScheduledExecutorService getMonitorService();

    /**
     * Returns the buffer factory for reported job events.
     *
     * @return the factory, or {@code null} to fall back to an in-memory buffer
     */
    EventBufferFactory getEventBufferFactory();

    /** @return whether this node currently owns the coordinator role */
    boolean isMasterNode();

    /**
     * Drops the metrics of a finished pipeline from the node's registry.
     *
     * @param pipelineLocation finished pipeline
     */
    void removeMetrics(PipelineLocation pipelineLocation);

    /**
     * Starts the real-time metrics service for the active coordinator.
     *
     * @param activeCoordinatorService coordinator whose jobs are reported
     */
    void startRealtimeMetricsService(CoordinatorService activeCoordinatorService);

    /** Stops the real-time metrics service of this node, if any. */
    void stopRealtimeMetricsService();

    /** @return the coordinator service of this node, or {@code null} before it is created */
    CoordinatorService getCoordinatorService();

    /** @return codec of task payloads on the active control plane */
    TaskPayloadSerializer getTaskPayloadSerializer();

    /**
     * Returns the connector package service of this node.
     *
     * @return the service, or {@code null} when the node does not keep connector packages
     */
    ConnectorPackageService getConnectorPackageService();
}
