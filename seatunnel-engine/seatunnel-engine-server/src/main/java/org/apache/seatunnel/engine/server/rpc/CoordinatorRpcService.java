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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.EngineRpcTarget;
import org.apache.seatunnel.engine.server.diagnostic.JobRuntimeDiagnostics;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.trace.TaskMappingBuilder;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Registers the coordinator control surface in the engine RPC registry.
 *
 * <p>The bodies no longer live in Hazelcast {@code Operation} classes: a node registers them once,
 * the relevant {@code Operation} becomes a thin envelope around them, and the quorum transport can
 * expose the same methods later. A handler resolves the coordinator on every call, so it follows a
 * coordinator switch without being re-registered.
 */
@Experimental
public final class CoordinatorRpcService {

    private CoordinatorRpcService() {}

    /**
     * Registers the coordinator methods for one node.
     *
     * @param registry transport-neutral registry of the node
     * @param server server that owns the coordinator
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void register(RpcRegistry registry, EngineRpcTarget server) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(server, "server");
        registry.register(
                CoordinatorRpc.JOB_STATUS,
                request -> {
                    long jobId = CoordinatorRpc.decodeJobStatusRequest(request);
                    JobStatus status = server.getCoordinatorService().getJobStatus(jobId);
                    return CoordinatorRpc.encodeJobStatusResponse(status.ordinal());
                });
        registry.register(
                CoordinatorRpc.NODE_HTTP_PORT,
                request -> {
                    CoordinatorRpc.decodeNodeHttpPortRequest(request);
                    return CoordinatorRpc.encodeNodeHttpPortResponse(server.getHttpPort());
                });
        registry.register(
                CoordinatorRpc.JOB_DETAIL_STATUS,
                request -> {
                    long jobId = CoordinatorRpc.decodeJobDetailStatusRequest(request);
                    String detail =
                            server.getCoordinatorService()
                                    .getJobHistoryService()
                                    .getJobDetailStateAsString(jobId);
                    return CoordinatorRpc.encodeTextResponse(detail);
                });
        registry.register(
                CoordinatorRpc.JOB_HISTORY,
                request -> {
                    CoordinatorRpc.decodeEmptyRequest(request);
                    String history =
                            server.getCoordinatorService().getJobHistoryService().listAllJob();
                    return CoordinatorRpc.encodeTextResponse(history);
                });
        registry.register(
                CoordinatorRpc.HEALTH_METRICS,
                request -> {
                    CoordinatorRpc.decodeEmptyRequest(request);
                    String metrics = server.getSeaTunnelHealthMonitor().getHealthMetrics().render();
                    return CoordinatorRpc.encodeTextResponse(metrics);
                });
        registry.register(
                CoordinatorRpc.PRINT_MESSAGE,
                request -> {
                    String message = CoordinatorRpc.decodeMessageRequest(request);
                    return CoordinatorRpc.encodeTextResponse(server.printMessage(message));
                });
        registry.register(
                CoordinatorRpc.JOB_TASK_MAPPING,
                request -> {
                    long jobId = CoordinatorRpc.decodeJobStatusRequest(request);
                    return CoordinatorRpc.encodeTextResponse(
                            JsonUtils.toJsonString(TaskMappingBuilder.build(server, jobId)));
                });
        registry.register(
                CoordinatorRpc.JOB_DIAGNOSTICS,
                request -> {
                    long jobId = CoordinatorRpc.decodeJobStatusRequest(request);
                    return CoordinatorRpc.encodeTextResponse(
                            JobRuntimeDiagnostics.build(server, jobId).toString());
                });
        registry.register(
                CoordinatorRpc.JOB_METRICS,
                request -> {
                    long jobId = CoordinatorRpc.decodeJobStatusRequest(request);
                    return CoordinatorRpc.encodeTextResponse(
                            JobMetricsUtil.toJsonString(
                                    server.getCoordinatorService()
                                            .getJobMetrics(jobId)
                                            .getMetrics()));
                });
        registry.register(
                CoordinatorRpc.RUNNING_JOB_METRICS,
                request -> {
                    CoordinatorRpc.decodeEmptyRequest(request);
                    return CoordinatorRpc.encodeTextResponse(
                            JobMetricsUtil.toJsonString(
                                    server.getCoordinatorService().getRunningJobMetrics()));
                });
        registry.register(
                CoordinatorRpc.REPORT_JOB_EVENTS,
                request -> {
                    List<Event> events = CoordinatorRpc.decodeJobEventsRequest(request);
                    EventProcessor processor = server.getEventProcessor();
                    if (processor == null) {
                        throw new ClusterUnavailableException(
                                "This node has no event processor; job events must be reported to "
                                        + "the coordinator");
                    }
                    for (Event event : events) {
                        processor.process(event);
                    }
                    return CoordinatorRpc.encodeEmptyResponse();
                });
        registry.register(
                CoordinatorRpc.REPORT_METRICS,
                request -> {
                    Map<TaskLocation, SeaTunnelMetricsContext> snapshot =
                            CoordinatorRpc.decodeMetricsSnapshotRequest(request);
                    // A task can report once more while the node is stopping; the metrics store is
                    // already closed then, and the snapshot would be discarded anyway.
                    if (snapshot != null && server.isRunning()) {
                        server.updateMetrics(snapshot);
                    }
                    return CoordinatorRpc.encodeEmptyResponse();
                });
    }

    /**
     * Removes every method registered by {@link #register}.
     *
     * @param registry registry the handlers were registered in
     */
    public static void unregister(RpcRegistry registry) {
        registry.unregister(CoordinatorRpc.JOB_STATUS);
        registry.unregister(CoordinatorRpc.NODE_HTTP_PORT);
        registry.unregister(CoordinatorRpc.JOB_DETAIL_STATUS);
        registry.unregister(CoordinatorRpc.JOB_HISTORY);
        registry.unregister(CoordinatorRpc.HEALTH_METRICS);
        registry.unregister(CoordinatorRpc.PRINT_MESSAGE);
        registry.unregister(CoordinatorRpc.JOB_TASK_MAPPING);
        registry.unregister(CoordinatorRpc.JOB_DIAGNOSTICS);
        registry.unregister(CoordinatorRpc.JOB_METRICS);
        registry.unregister(CoordinatorRpc.RUNNING_JOB_METRICS);
        registry.unregister(CoordinatorRpc.REPORT_JOB_EVENTS);
        registry.unregister(CoordinatorRpc.REPORT_METRICS);
    }
}
