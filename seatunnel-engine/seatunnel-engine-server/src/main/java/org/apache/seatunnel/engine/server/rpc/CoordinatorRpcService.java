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
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.protocol.CoordinatorClientProtocol;
import org.apache.seatunnel.engine.server.EngineRpcTarget;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.diagnostic.JobRuntimeDiagnostics;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.service.jar.ConnectorPackageService;
import org.apache.seatunnel.engine.server.trace.TaskMappingBuilder;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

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
                    long jobId = CoordinatorClientProtocol.decodeJobStatusRequest(request);
                    JobStatus status = server.getCoordinatorService().getJobStatus(jobId);
                    return CoordinatorClientProtocol.encodeJobStatusResponse(status.ordinal());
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
                    long jobId = CoordinatorClientProtocol.decodeJobDetailStatusRequest(request);
                    String detail =
                            server.getCoordinatorService()
                                    .getJobHistoryService()
                                    .getJobDetailStateAsString(jobId);
                    return CoordinatorClientProtocol.encodeTextResponse(detail);
                });
        registry.register(
                CoordinatorRpc.JOB_HISTORY,
                request -> {
                    CoordinatorClientProtocol.decodeEmptyRequest(request);
                    String history =
                            server.getCoordinatorService().getJobHistoryService().listAllJob();
                    return CoordinatorClientProtocol.encodeTextResponse(history);
                });
        registry.register(
                CoordinatorRpc.HEALTH_METRICS,
                request -> {
                    CoordinatorClientProtocol.decodeEmptyRequest(request);
                    String metrics = server.getSeaTunnelHealthMonitor().getHealthMetrics().render();
                    return CoordinatorClientProtocol.encodeTextResponse(metrics);
                });
        registry.register(
                CoordinatorRpc.PRINT_MESSAGE,
                request -> {
                    String message = CoordinatorClientProtocol.decodeMessageRequest(request);
                    return CoordinatorClientProtocol.encodeTextResponse(
                            server.printMessage(message));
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
                    long jobId = CoordinatorClientProtocol.decodeJobStatusRequest(request);
                    return CoordinatorClientProtocol.encodeTextResponse(
                            JobMetricsUtil.toJsonString(
                                    server.getCoordinatorService()
                                            .getJobMetrics(jobId)
                                            .getMetrics()));
                });
        registry.register(
                CoordinatorRpc.RUNNING_JOB_METRICS,
                request -> {
                    CoordinatorClientProtocol.decodeEmptyRequest(request);
                    return CoordinatorClientProtocol.encodeTextResponse(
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
        registry.register(
                CoordinatorRpc.SUBMIT_JOB,
                request -> {
                    CoordinatorClientProtocol.SubmitJobRequest submission =
                            CoordinatorClientProtocol.decodeSubmitJobRequest(request);
                    server.getCoordinatorService()
                            .submitJob(
                                    submission.getJobId(),
                                    submission.getJobImmutableInformation(),
                                    submission.isStartWithSavePoint())
                            .get();
                    return CoordinatorClientProtocol.encodeEmptyResponse();
                });
        registry.register(
                CoordinatorRpc.JOB_RESULT,
                request -> {
                    long jobId = CoordinatorClientProtocol.decodeJobIdRequest(request);
                    // The caller polls the status first, so a terminal state is already known and
                    // this call returns immediately.
                    JobResult result =
                            server.getCoordinatorService().waitForJobComplete(jobId).get();
                    return CoordinatorClientProtocol.encodeJobResultResponse(result);
                });
        registry.register(
                CoordinatorRpc.CANCEL_JOB,
                request -> {
                    CoordinatorClientProtocol.CancelJobRequest cancellation =
                            CoordinatorClientProtocol.decodeCancelJobRequest(request);
                    if (cancellation.isForce()) {
                        server.getCoordinatorService().stopJob(cancellation.getJobId()).get();
                    } else {
                        server.getCoordinatorService().cancelJob(cancellation.getJobId()).get();
                    }
                    return CoordinatorClientProtocol.encodeEmptyResponse();
                });
        registry.register(
                CoordinatorRpc.SAVEPOINT_JOB,
                request -> {
                    long jobId = CoordinatorClientProtocol.decodeJobIdRequest(request);
                    server.getCoordinatorService().savePoint(jobId).get();
                    return CoordinatorClientProtocol.encodeEmptyResponse();
                });
        registry.register(
                CoordinatorRpc.JOB_INFO,
                request -> {
                    long jobId = CoordinatorClientProtocol.decodeJobIdRequest(request);
                    return CoordinatorClientProtocol.encodeJobInfoResponse(
                            server.getCoordinatorService().getJobInfo(jobId));
                });
        registry.register(
                CoordinatorRpc.JOB_CHECKPOINT_DATA,
                request -> {
                    CoordinatorClientProtocol.JobCheckpointDataRequest dataRequest =
                            CoordinatorClientProtocol.decodeJobCheckpointDataRequest(request);
                    RestoreMode restoreMode =
                            RestoreMode.fromCode(dataRequest.getRestoreModeCode());
                    String jobId = String.valueOf(dataRequest.getJobId());
                    List<JobPipelineCheckpointData> data =
                            restoreMode.isRestore()
                                    ? server.getCheckpointService()
                                            .getLatestCheckpointData(jobId, restoreMode)
                                    : server.getCheckpointService().getLatestCheckpointData(jobId);
                    return CoordinatorClientProtocol.encodeJobCheckpointDataResponse(data);
                });
        registry.register(
                CoordinatorRpc.CHECKPOINT_OVERVIEW,
                request -> {
                    long jobId = CoordinatorClientProtocol.decodeJobIdRequest(request);
                    CheckpointMonitorService monitor = server.getCheckpointMonitorService();
                    Optional<CheckpointOverview> overview =
                            monitor == null ? Optional.empty() : monitor.getOverview(jobId);
                    return CoordinatorClientProtocol.encodeCheckpointOverviewResponse(
                            overview.orElse(null));
                });
        registry.register(
                CoordinatorRpc.CHECKPOINT_HISTORY,
                request -> {
                    CoordinatorClientProtocol.CheckpointHistoryRequest historyRequest =
                            CoordinatorClientProtocol.decodeCheckpointHistoryRequest(request);
                    CheckpointMonitorService monitor = server.getCheckpointMonitorService();
                    List<CheckpointHistoryEntry> entries =
                            monitor == null
                                    ? Collections.emptyList()
                                    : monitor.getHistory(
                                            historyRequest.getJobId(),
                                            historyRequest.getPipelineId() < 0
                                                    ? null
                                                    : historyRequest.getPipelineId(),
                                            historyRequest.getLimit(),
                                            historyRequest.getStatusOrdinal() < 0
                                                    ? null
                                                    : CheckpointStatus.values()[
                                                            historyRequest.getStatusOrdinal()]);
                    return CoordinatorClientProtocol.encodeCheckpointHistoryResponse(entries);
                });
        registry.register(
                CoordinatorRpc.NEW_JOB_ID,
                request -> {
                    CoordinatorClientProtocol.decodeEmptyRequest(request);
                    return CoordinatorClientProtocol.encodeNewJobIdResponse(
                            server.getCoordinatorService().getNewJobId());
                });
        registry.register(
                CoordinatorRpc.UPLOAD_CONNECTOR_JAR,
                request -> {
                    CoordinatorClientProtocol.UploadConnectorJarRequest upload =
                            CoordinatorClientProtocol.decodeUploadConnectorJarRequest(request);
                    ConnectorPackageService connectorPackageService =
                            server.getConnectorPackageService();
                    if (connectorPackageService == null) {
                        throw new ClusterUnavailableException(
                                "This node stores no connector jars; enable "
                                        + "seatunnel.engine.connector-jar-storage.enable on the "
                                        + "coordinator to upload jars dynamically");
                    }
                    return CoordinatorClientProtocol.encodeUploadConnectorJarResponse(
                            connectorPackageService.storageConnectorJarFile(
                                    upload.getJobId(), upload.getConnectorJar()));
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
        registry.unregister(CoordinatorRpc.SUBMIT_JOB);
        registry.unregister(CoordinatorRpc.JOB_RESULT);
        registry.unregister(CoordinatorRpc.CANCEL_JOB);
        registry.unregister(CoordinatorRpc.SAVEPOINT_JOB);
        registry.unregister(CoordinatorRpc.JOB_INFO);
        registry.unregister(CoordinatorRpc.JOB_CHECKPOINT_DATA);
        registry.unregister(CoordinatorRpc.CHECKPOINT_OVERVIEW);
        registry.unregister(CoordinatorRpc.CHECKPOINT_HISTORY);
        registry.unregister(CoordinatorRpc.NEW_JOB_ID);
        registry.unregister(CoordinatorRpc.UPLOAD_CONNECTOR_JAR);
    }
}
