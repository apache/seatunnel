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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.cluster.metrics.ClusterMetricCollector;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.job.JobStateEvent;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.protocol.MemberObservationProtocol;
import org.apache.seatunnel.engine.protocol.MemberObservationProtocol.Operation;
import org.apache.seatunnel.engine.protocol.MetricSample;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.CheckpointService;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.JobDispatcher;
import org.apache.seatunnel.engine.server.MemberBindings;
import org.apache.seatunnel.engine.server.WorkerTaskExecutor;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;
import org.apache.seatunnel.engine.server.resourcemanager.resource.OverviewInfo;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;
import org.apache.seatunnel.engine.server.rest.service.RestJobGateway;
import org.apache.seatunnel.engine.server.rest.service.RestServices;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class MemberObservabilityGatewayTest {
    private final MemberEndpoint master = new MemberEndpoint("coordinator", 5801);
    private final MemberEndpoint destination = new MemberEndpoint("coordinator", 5913);
    private final EngineMember source = mock(EngineMember.class);
    private final EngineMember target = mock(EngineMember.class);
    private final JobDispatcher dispatcher = mock(JobDispatcher.class);
    private final MemberBindings bindings = mock(MemberBindings.class);
    private final MemberRpcTransport transport = mock(MemberRpcTransport.class);
    private final RestJobGateway legacy = mock(RestJobGateway.class);
    private final MemberObservabilityGateway gateway =
            new MemberObservabilityGateway(source, transport, member -> destination);

    @BeforeEach
    void routeToCurrentMember() {
        ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
        when(source.getClusterBackend()).thenReturn(cluster);
        when(target.getClusterBackend()).thenReturn(cluster);
        when(cluster.coordinatorEndpoint()).thenReturn(master);
        when(cluster.memberEndpoints()).thenReturn(List.of(master));
        when(cluster.localEndpoint()).thenReturn(master);
        when(target.getCoordinatorService()).thenReturn(dispatcher);
        when(target.getMemberBindings()).thenReturn(bindings);
        when(transport.request(eq(destination), any()))
                .thenAnswer(
                        call ->
                                new CompletableFuture<>(
                                        MemberRpcCaller.fromMember(
                                                        master,
                                                        frame ->
                                                                MemberObservabilityGateway.handle(
                                                                        target, frame),
                                                        call.getArgument(1))
                                                .toCompletableFuture()));
    }

    @Test
    void statusAndCancellationPreserveIdsAboveDoublePrecision() {
        MemberJobRequests jobs = new MemberJobRequests(gateway, legacy, () -> true);
        long id = Long.MAX_VALUE;
        when(dispatcher.getJobStatus(id)).thenReturn(JobStatus.RUNNING);
        when(dispatcher.cancelJob(id))
                .thenReturn(
                        new PassiveCompletableFuture<>(CompletableFuture.completedFuture(null)));
        assertEquals(JobStatus.RUNNING, jobs.status(id));
        jobs.cancel(id, false);
        verify(dispatcher).cancelJob(id);
        verifyNoInteractions(legacy);
    }

    @Test
    void readsJobViewsAndSlicesHistoryOnTheStoreOwner() {
        EngineConfig config = mock(EngineConfig.class);
        when(source.getSeaTunnelConfig()).thenReturn(() -> config);
        MemberRpcServices rpc = mock(MemberRpcServices.class);
        when(source.getRpcServices()).thenReturn(rpc);
        when(rpc.observability()).thenReturn(gateway);
        RestServices services = mock(RestServices.class);
        JobInfoService owner = mock(JobInfoService.class);
        when(bindings.restServices()).thenReturn(services);
        when(services.getJobInfo()).thenReturn(owner);

        long id = Long.MAX_VALUE;
        ObjectNode detail = JsonUtils.createObjectNode().put("jobId", id);
        ArrayNode rows = JsonUtils.createArrayNode().add(detail);
        ArrayNode summary = JsonUtils.createArrayNode().add(id);
        when(owner.getJobInfoJson(id)).thenReturn(detail);
        when(owner.getRunningJobsJson()).thenReturn(rows);
        when(owner.getRunningJobsSummaryJson()).thenReturn(summary);
        when(owner.getJobsByStateJson("FINISHED")).thenReturn(rows);
        when(owner.getJobsByStateJson("FINISHED", 3, 1))
                .thenReturn(new JobInfoService.JobPage(rows, 5));

        MemberJobRequests requests = new MemberJobRequests(gateway, legacy, () -> true);
        JobInfoService worker = requests.service();
        assertEquals(detail, worker.getJobInfoJson(id));
        assertEquals(rows, worker.getRunningJobsJson());
        assertEquals(summary, worker.getRunningJobsSummaryJson());
        assertEquals(rows, worker.getJobsByStateJson("FINISHED"));
        JobInfoService.JobPage page = worker.getJobsByStateJson("FINISHED", 3, 1);
        assertEquals(rows, page.getData());
        assertEquals(5, page.getTotal());
        verify(source, never()).getEngineContext();
        verifyNoInteractions(legacy);

        when(source.getClusterBackend().isLocalCoordinator()).thenReturn(true);
        assertNull(requests.remoteJobReader());
        when(source.getClusterBackend().isLocalCoordinator()).thenReturn(false);
        when(config.usesNativeMemberServices()).thenReturn(true);
        assertNull(requests.remoteJobReader());
    }

    @Test
    void routesIndependentOverviewAndCheckpointReadsToTheirOwner() {
        RestServices services =
                gateway.routeOwnerReads(mock(RestServices.class, CALLS_REAL_METHODS));
        Map<String, String> tags = Map.of("region", "west");
        OverviewInfo counts = new OverviewInfo();
        counts.setFinishedJobs(Long.MAX_VALUE);
        when(dispatcher.getOverviewInfo(tags)).thenReturn(counts);
        assertEquals(
                Long.MAX_VALUE, services.getOverview().getOverviewInfo(tags).getFinishedJobs());

        long jobId = 42L;
        assertEquals(
                "42", services.getCheckpointMonitorRest().getOverview(jobId).get("jobId").asText());
        CheckpointMonitorService monitor = mock(CheckpointMonitorService.class);
        when(target.getCheckpointMonitorService()).thenReturn(monitor);
        services.getCheckpointMonitorRest().getOverview(jobId);
        verify(monitor).getOverview(jobId);
        verify(source, never()).getCheckpointMonitorService();
    }

    @Test
    void rejectsJobReadsDeliveredToTheFormerCoordinator() {
        when(target.getCoordinatorService())
                .thenThrow(new IllegalStateException("ownership changed"));
        assertThrows(
                java.util.concurrent.CompletionException.class,
                () -> gateway.jobReader().getRunningJobsJson());
        verifyNoInteractions(bindings);
    }

    @Test
    void forwardsRestDefinitionBeforeLoadingPlugins() {
        RestServices services = mock(RestServices.class);
        JobInfoService coordinatorJobs = mock(JobInfoService.class);
        when(legacy.localServer(false)).thenReturn(source);
        when(bindings.restServices()).thenReturn(services);
        when(services.getJobInfo()).thenReturn(coordinatorJobs);
        Map<String, String> params = Map.of("jobName", "forwarded");
        when(coordinatorJobs.submitJob(eq(params), any(Config.class)))
                .thenReturn(JsonUtils.createObjectNode().put("jobId", "77"));
        Config config = ConfigFactory.parseString("env { parallelism=2 }");
        assertEquals(
                "77",
                gateway.jobInfo(legacy, () -> true)
                        .submitJob(params, config)
                        .get("jobId")
                        .asText());
        ArgumentCaptor<Config> forwarded = ArgumentCaptor.forClass(Config.class);
        verify(coordinatorJobs).submitJob(eq(params), forwarded.capture());
        assertEquals(config.root().unwrapped(), forwarded.getValue().root().unwrapped());
    }

    @Test
    void preservesConnectorStateAndRestoreSelection() {
        CheckpointService checkpoints = mock(CheckpointService.class);
        when(target.getCheckpointService()).thenReturn(checkpoints);
        byte[] opaqueState = new byte[] {0, 77, -1};
        JobPipelineCheckpointData snapshot =
                JobPipelineCheckpointData.builder()
                        .jobId(12)
                        .pipelineId(1)
                        .checkpointId(Long.MAX_VALUE)
                        .taskStates(
                                Map.of(
                                        "source",
                                        new JobPipelineCheckpointData.ActionState(
                                                List.of(opaqueState), List.of())))
                        .build();
        when(checkpoints.getLatestCheckpointData("12", RestoreMode.CHECKPOINT))
                .thenReturn(List.of(snapshot));
        JobPipelineCheckpointData restored =
                new MemberJobRequests(gateway, legacy, () -> true)
                        .checkpoints(12, RestoreMode.CHECKPOINT)
                        .get(0);
        assertEquals(Long.MAX_VALUE, restored.getCheckpointId());
        assertArrayEquals(
                opaqueState, restored.getTaskStates().get("source").getCoordinatorState().get(0));
    }

    @Test
    void fallsBackForLegacyPeer() {
        when(legacy.status(3L)).thenReturn(JobStatus.FINISHED);
        assertEquals(
                JobStatus.FINISHED, new MemberJobRequests(gateway, legacy, () -> false).status(3L));
        verifyNoInteractions(transport);
    }

    @Test
    void rejectsMalformedCancelWithoutSideEffects() throws Exception {
        byte[] frame =
                MemberObservationProtocol.encode(Operation.CANCEL, "{\"jobId\":23,\"force\":true}");
        byte[] trailing = Arrays.copyOf(frame, frame.length + 1);
        assertThrows(IOException.class, () -> MemberObservabilityGateway.handle(target, trailing));
        assertThrows(
                IOException.class,
                () ->
                        MemberObservabilityGateway.handle(
                                target, Arrays.copyOf(frame, frame.length - 1)));
        verifyNoInteractions(dispatcher);
    }

    @Test
    void eventBatchPreservesNestedColumnNamesAndJobLifecycle() {
        EventProcessor processor = mock(EventProcessor.class);
        when(dispatcher.getEventProcessor()).thenReturn(processor);
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"field.with,punctuation"},
                        new SeaTunnelDataType<?>[] {
                            new MapType<>(BasicType.STRING_TYPE, new DecimalType(19, 4))
                        });
        AlterTableAddColumnEvent change =
                AlterTableAddColumnEvent.add(
                        TableIdentifier.of("catalog", "db", "table"),
                        new PhysicalColumn("payload", schema, null, null, true, null, "data"));
        gateway.eventReporter()
                .report(List.of(change, new JobStateEvent(73L, "copy", JobStatus.RUNNING)));
        ArgumentCaptor<Event> events = ArgumentCaptor.forClass(Event.class);
        verify(processor, times(2)).process(events.capture());
        assertEquals(
                schema,
                ((AlterTableAddColumnEvent) events.getAllValues().get(0))
                        .getColumn()
                        .getDataType());
        assertEquals("73", ((JobStateEvent) events.getAllValues().get(1)).getJobId());
    }

    @Test
    void rejectsWorkersAttemptingCoordinatorMetricReads() throws Exception {
        byte[] request =
                MemberObservationProtocol.encode(Operation.WORKER_JOBS, "{\"jobIds\":[14]}");
        MemberEndpoint worker = new MemberEndpoint("worker", 5801);
        assertThrows(
                SecurityException.class,
                () ->
                        MemberRpcCaller.fromMember(
                                worker,
                                frame -> MemberObservabilityGateway.handle(target, frame),
                                request));
        assertThrows(
                SecurityException.class, () -> MemberObservabilityGateway.handle(target, request));
        verifyNoInteractions(bindings);
    }

    @Test
    void preservesLongSchemaDefaultsWithoutFloatingPointConversion() {
        EventProcessor processor = mock(EventProcessor.class);
        when(dispatcher.getEventProcessor()).thenReturn(processor);
        PhysicalColumn column =
                new PhysicalColumn(
                        "sequence",
                        BasicType.LONG_TYPE,
                        null,
                        null,
                        true,
                        Long.MAX_VALUE,
                        "sequence default");
        gateway.eventReporter()
                .report(
                        List.of(
                                AlterTableAddColumnEvent.add(
                                        TableIdentifier.of("catalog", "db", "t"), column)));
        ArgumentCaptor<Event> event = ArgumentCaptor.forClass(Event.class);
        verify(processor).process(event.capture());
        assertEquals(column, ((AlterTableAddColumnEvent) event.getValue()).getColumn());
    }

    @Test
    void filtersMetricSamplesBeforeTransportAndPreservesLongValues() throws Exception {
        WorkerTaskExecutor worker = mock(WorkerTaskExecutor.class);
        when(target.getTaskExecutionService()).thenReturn(worker);
        doAnswer(
                        call -> {
                            ClusterMetricCollector metrics =
                                    call.<ClusterMetricCollector>getArgument(0)
                                            .withTag(MetricTags.JOB_ID, "14");
                            metrics.collect("records.in", "count", Long.MAX_VALUE);
                            metrics.collect("other", "count", 1L);
                            return null;
                        })
                .when(worker)
                .collectMetrics(any());
        WorkerMetricQueries queries = gateway.workerMetrics();
        RawJobMetrics snapshot = queries.jobs(master, Set.of(14L), new String[] {"records"}).get();
        MetricSample.Receiver receiver = mock(MetricSample.Receiver.class);
        queries.read(snapshot.getBlob(), receiver);
        ArgumentCaptor<MetricSample> descriptor = ArgumentCaptor.forClass(MetricSample.class);
        verify(receiver).consumeLong(descriptor.capture(), eq(Long.MAX_VALUE));
        assertEquals("records.in", descriptor.getValue().name());
        assertEquals("count", descriptor.getValue().tag(MetricTags.UNIT));
    }
}
