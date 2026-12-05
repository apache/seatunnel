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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigParseOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigSyntax;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.protocol.MemberObservationProtocol;
import org.apache.seatunnel.engine.protocol.MemberObservationProtocol.Operation;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointReader;
import org.apache.seatunnel.engine.server.diagnostic.JobRuntimeDiagnostics;
import org.apache.seatunnel.engine.server.diagnostic.PendingDiagnosticsCollector;
import org.apache.seatunnel.engine.server.diagnostic.PendingJobsResponse;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.event.JobEventReporter;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;
import org.apache.seatunnel.engine.server.resourcemanager.resource.OverviewInfo;
import org.apache.seatunnel.engine.server.rest.service.CheckpointMonitorRestService;
import org.apache.seatunnel.engine.server.rest.service.JobInfoQuery;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;
import org.apache.seatunnel.engine.server.rest.service.OverviewService;
import org.apache.seatunnel.engine.server.rest.service.PendingJobsQuery;
import org.apache.seatunnel.engine.server.rest.service.RestJobGateway;
import org.apache.seatunnel.engine.server.rest.service.RestServices;
import org.apache.seatunnel.engine.server.trace.TaskMappingBuilder;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonDeserializer;
import com.google.gson.TypeAdapter;
import com.google.gson.reflect.TypeToken;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonWriter;
import lombok.AllArgsConstructor;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Type;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;

/** Routes job control, event reporting and scrapes over the selected member transport. */
@AllArgsConstructor
public final class MemberObservabilityGateway implements CheckpointReader, PendingJobsQuery {
    static final Gson JSON = jsonCodec().create();
    private static final Type TAGS = new TypeToken<Map<String, String>>() {}.getType();
    private final JobInfoQuery jobReader = new MemberJobQueries(this);
    private final EngineMember member;
    private final MemberRpcTransport transport;
    private final Function<MemberEndpoint, MemberEndpoint> endpoints;

    /**
     * Binary fields carry opaque state from checkpoint storage or connector events. Encoding them
     * as Base64 preserves the bytes and avoids allocating a JSON number for every byte.
     */
    static GsonBuilder jsonCodec() {
        TypeAdapter<byte[]> bytes =
                new TypeAdapter<byte[]>() {
                    @Override
                    public void write(JsonWriter output, byte[] value) throws IOException {
                        output.value(Base64.getEncoder().encodeToString(value));
                    }

                    @Override
                    public byte[] read(JsonReader input) throws IOException {
                        return Base64.getDecoder().decode(input.nextString());
                    }
                };
        // The 3.1 launcher can provide an older Gson. Jackson preserves integral values in
        // untyped configuration maps, including job IDs beyond the exact range of a double.
        JsonDeserializer<Map<String, Object>> options =
                (json, type, context) ->
                        JsonUtils.toMap(json.toString(), String.class, Object.class);
        return new GsonBuilder()
                .registerTypeAdapter(new TypeToken<Map<String, Object>>() {}.getType(), options)
                .registerTypeAdapter(byte[].class, bytes.nullSafe());
    }

    EngineMember localMember() {
        return member;
    }

    public static boolean handles(byte[] frame) {
        return MemberObservationProtocol.matches(frame);
    }

    /** Selects job-control requests per coordinator, including restore reads by legacy planners. */
    public RestJobGateway jobGateway(RestJobGateway local, BooleanSupplier modern) {
        return new MemberJobRequests(this, local, modern);
    }

    /**
     * Installs the authoritative readers for an independently stored member. Each HTTP request
     * observes the current election, including requests that arrive after a coordinator change.
     */
    public RestServices routeOwnerReads(RestServices services) {
        return services.withCheckpointMonitorRest(
                        new CheckpointMonitorRestService(
                                () ->
                                        member.getClusterBackend().isLocalCoordinator()
                                                ? member.getCheckpointMonitorService()
                                                : this))
                .withOverview(
                        new OverviewService(
                                tags ->
                                        member.getClusterBackend().isLocalCoordinator()
                                                ? member.getCoordinatorService()
                                                        .getOverviewInfo(tags)
                                                : coordinator(
                                                        Operation.OVERVIEW,
                                                        tags,
                                                        OverviewInfo.class)));
    }

    /** Reads job details and listings from the coordinator selected for each request. */
    public JobInfoQuery jobReader() {
        return jobReader;
    }

    public JobInfoService jobInfo(RestJobGateway local, BooleanSupplier modern) {
        return new MemberJobRequests(this, local, modern).service();
    }

    public WorkerMetricQueries workerMetrics() {
        return workerMetrics(target -> true, null);
    }

    public WorkerMetricQueries workerMetrics(
            Predicate<MemberEndpoint> supportsFrames, WorkerMetricQueries legacy) {
        return new MemberMetricQueries(this, member, supportsFrames, legacy);
    }

    public JobEventReporter eventReporter(
            Predicate<MemberEndpoint> supportsFrames, JobEventReporter legacy) {
        JobEventReporter modern = eventReporter();
        return events -> {
            MemberEndpoint coordinator = member.getClusterBackend().coordinatorEndpoint();
            if (coordinator != null && supportsFrames.test(coordinator)) {
                modern.report(events);
            } else {
                legacy.report(events);
            }
        };
    }

    public JobEventReporter eventReporter() {
        return events -> coordinator(Operation.EVENTS, MemberEventBatch.encode(events), Void.class);
    }

    public String taskMapping(long jobId) {
        return coordinator(Operation.TASK_MAPPING, jobId, String.class);
    }

    public int httpPort(MemberEndpoint target) {
        return this.<Integer>request(target, Operation.HTTP_PORT, null, Integer.class).join();
    }

    public CompletableFuture<String> health(MemberEndpoint target) {
        return request(target, Operation.HEALTH, null, String.class);
    }

    public void removeWorkerLogs(long jobId, ExecutionAddress worker) {
        request(
                        new MemberEndpoint(worker.getHostname(), worker.getPort()),
                        Operation.CLEAN_LOG,
                        jobId,
                        Void.class)
                .join();
    }

    @Override
    public PendingJobsResponse getPendingJobs(Map<String, String> tags, Long jobId, int limit) {
        return coordinator(
                Operation.PENDING,
                new Query(tags, jobId, null, limit, null),
                PendingJobsResponse.class);
    }

    public OverviewInfo getOverviewInfo(Map<String, String> tags) {
        if (member.getClusterBackend().coordinatorEndpoint() == null) {
            return new OverviewInfo();
        }
        return coordinator(Operation.OVERVIEW, tags, OverviewInfo.class);
    }

    public WorkerResourceSnapshot getWorkerResources() {
        MemberEndpoint coordinator = member.getClusterBackend().coordinatorEndpoint();
        return coordinator == null
                ? new WorkerResourceSnapshot(
                        false, System.currentTimeMillis(), Collections.emptyList())
                : workerResources(coordinator);
    }

    /** Reads the worker inventory from the coordinator chosen for this request. */
    public WorkerResourceSnapshot workerResources(MemberEndpoint coordinator) {
        return this.<WorkerResourceSnapshot>request(
                        coordinator, Operation.WORKERS, null, WorkerResourceSnapshot.class)
                .join();
    }

    @Override
    public Optional<CheckpointOverview> getOverview(long jobId) {
        return Optional.ofNullable(
                coordinator(Operation.CHECKPOINT_OVERVIEW, jobId, CheckpointOverview.class));
    }

    @Override
    public List<CheckpointHistoryEntry> getHistory(
            long jobId, Integer pipelineId, int limit, CheckpointStatus status) {
        return coordinator(
                Operation.CHECKPOINT_HISTORY,
                new Query(null, jobId, pipelineId, limit, status),
                new TypeToken<List<CheckpointHistoryEntry>>() {}.getType());
    }

    <T> T coordinator(Operation op, Object body, Type response) {
        return atCoordinator(op, target -> this.<T>request(target, op, body, response));
    }

    String coordinatorJson(Operation op, Object body) {
        return atCoordinator(op, target -> requestJson(target, op, body));
    }

    private <T> T atCoordinator(Operation op, Function<MemberEndpoint, CompletableFuture<T>> call) {
        MemberEndpoint target = member.getClusterBackend().coordinatorEndpoint();
        if (target == null) {
            throw member.getClusterBackend()
                    .coordinatorUnavailable("Coordinator is unavailable for " + op);
        }
        try {
            return call.apply(target).join();
        } catch (CompletionException failure) {
            // HTTP maps a rejected user request to 400 on either member. A transport failure is
            // 500.
            if (failure.getCause() instanceof IllegalArgumentException) {
                throw (IllegalArgumentException) failure.getCause();
            }
            throw failure;
        }
    }

    <T> CompletableFuture<T> request(
            MemberEndpoint target, Operation op, Object body, Type response) {
        return requestJson(target, op, body)
                .thenApply(json -> response == Void.class ? null : JSON.fromJson(json, response));
    }

    CompletableFuture<String> requestJson(MemberEndpoint target, Operation op, Object body) {
        try {
            byte[] frame = MemberObservationProtocol.encode(op, JSON.toJson(body));
            return transport
                    .request(endpoints.apply(target), frame)
                    .thenApply(
                            reply -> {
                                try {
                                    return MemberObservationProtocol.decode(reply).responseTo(op);
                                } catch (IOException ex) {
                                    throw new UncheckedIOException(ex);
                                }
                            });
        } catch (IOException | RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    /** Validates a complete frame before applying the operation to this member's local services. */
    public static CompletionStage<byte[]> handle(EngineMember member, byte[] frame)
            throws Exception {
        MemberObservationProtocol.Message message = MemberObservationProtocol.decode(frame);
        Object result = invoke(member, message.operation, message.json);
        String json = result instanceof JsonNode ? result.toString() : JSON.toJson(result);
        return CompletableFuture.completedFuture(
                MemberObservationProtocol.encode(message.operation, json));
    }

    private static Object invoke(EngineMember member, Operation op, String body) throws Exception {
        switch (op) {
            case JOB_DETAIL:
            case RUNNING_JOBS:
            case FINISHED_JOBS:
            case FINISHED_JOB_PAGE:
                return MemberJobQueries.read(member, op, body);
            case STATUS:
                return member.getCoordinatorService().getJobStatus(id(body));
            case TASK_MAPPING:
                member.getCoordinatorService();
                return JsonUtils.toJsonString(TaskMappingBuilder.build(member, id(body)));
            case DAG:
                return member.getCoordinatorService().getJobDagInfo(id(body));
            case METRICS:
                return member.getCoordinatorService().getJobMetrics(id(body)).toJsonString();
            case DIAGNOSTICS:
                member.getCoordinatorService();
                return JobRuntimeDiagnostics.build(member, id(body)).toString();
            case CANCEL:
                {
                    MemberJobRequests.Cancellation cancel =
                            JSON.fromJson(body, MemberJobRequests.Cancellation.class);
                    if (cancel.jobId == null || cancel.force == null) {
                        throw new IllegalArgumentException("Missing job id or cancellation mode");
                    }
                    if (cancel.force) {
                        member.getCoordinatorService().stopJob(cancel.jobId).join();
                    } else {
                        member.getCoordinatorService().cancelJob(cancel.jobId).join();
                    }
                    return null;
                }
            case SAVEPOINT:
                member.getCoordinatorService().triggerSavepoint(id(body)).join();
                return null;
            case SUBMIT:
                {
                    member.getCoordinatorService();
                    MemberJobRequests.Definition job =
                            JSON.fromJson(body, MemberJobRequests.Definition.class);
                    return member.getMemberBindings()
                            .restServices()
                            .getJobInfo()
                            .submitJob(
                                    job.parameters,
                                    ConfigFactory.parseString(
                                            job.config,
                                            ConfigParseOptions.defaults()
                                                    .setSyntax(ConfigSyntax.JSON)))
                            .toString();
                }
            case CHECKPOINTS:
                {
                    member.getCoordinatorService();
                    MemberJobRequests.Restore restore =
                            JSON.fromJson(body, MemberJobRequests.Restore.class);
                    String id = Long.toString(restore.jobId);
                    return restore.mode.isRestore()
                            ? member.getCheckpointService()
                                    .getLatestCheckpointData(id, restore.mode)
                            : member.getCheckpointService().getLatestCheckpointData(id);
                }
            case EVENTS:
                MemberEventBatch.deliver(
                        JSON.fromJson(body, MemberEventBatch.class),
                        member.getCoordinatorService().getEventProcessor());
                return null;
            case WORKER_JOBS:
            case WORKER_GROUPS:
                return MemberMetricQueries.capture(member, op, body);
            case HTTP_PORT:
                return member.getHttpPort();
            case HEALTH:
                return member.getMemberBindings().localHealthMetrics();
            case CLEAN_LOG:
                long jobId = id(body);
                if (member.getTaskLogManagerService() != null) {
                    member.getTaskLogManagerService().clean(jobId);
                }
                return null;
            case OVERVIEW:
                return member.getCoordinatorService().getOverviewInfo(JSON.fromJson(body, TAGS));
            case PENDING:
                {
                    Query q = JSON.fromJson(body, Query.class);
                    return member.getCoordinatorService().getPendingJobs(q.tags, q.jobId, q.limit);
                }
            case WORKERS:
                return PendingDiagnosticsCollector.collectWorkerResourceSnapshot(
                        member.getCoordinatorService().getResourceManager());
            case CHECKPOINT_OVERVIEW:
                {
                    member.getCoordinatorService();
                    CheckpointReader monitor = member.getCheckpointMonitorService();
                    return monitor == null ? null : monitor.getOverview(id(body)).orElse(null);
                }
            case CHECKPOINT_HISTORY:
                {
                    Query q = JSON.fromJson(body, Query.class);
                    member.getCoordinatorService();
                    CheckpointReader monitor = member.getCheckpointMonitorService();
                    return monitor == null
                            ? Collections.emptyList()
                            : monitor.getHistory(q.jobId, q.pipelineId, q.limit, q.status);
                }
            default:
                throw new AssertionError(op);
        }
    }

    private static long id(String body) {
        return JSON.fromJson(body, Long.class);
    }

    @AllArgsConstructor
    private static final class Query {
        Map<String, String> tags;
        Long jobId;
        Integer pipelineId;
        int limit;
        CheckpointStatus status;
    }
}
