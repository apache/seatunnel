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

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.api.event.EventType;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelHealthMonitor;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class CoordinatorRpcServiceTest {

    private InMemoryRpcDispatcher dispatcher;
    private SeaTunnelServer server;
    private CoordinatorService coordinatorService;

    @BeforeEach
    void setUp() {
        dispatcher = new InMemoryRpcDispatcher();
        server = Mockito.mock(SeaTunnelServer.class);
        coordinatorService = Mockito.mock(CoordinatorService.class);
        Mockito.when(server.getCoordinatorService()).thenReturn(coordinatorService);
    }

    @Test
    void registersEveryControlMethod() {
        CoordinatorRpcService.register(dispatcher, server);

        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.JOB_STATUS).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.NODE_HTTP_PORT).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.JOB_DETAIL_STATUS).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.JOB_HISTORY).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.HEALTH_METRICS).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.PRINT_MESSAGE).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.JOB_TASK_MAPPING).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.JOB_DIAGNOSTICS).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.JOB_METRICS).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.RUNNING_JOB_METRICS).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.REPORT_JOB_EVENTS).isPresent());
        Assertions.assertTrue(dispatcher.handler(CoordinatorRpc.REPORT_METRICS).isPresent());
    }

    @Test
    void jobEventsRoundTripAndReachTheEventProcessor() {
        EventProcessor processor = Mockito.mock(EventProcessor.class);
        Mockito.when(server.getEventProcessor()).thenReturn(processor);
        List<Event> events = Arrays.asList(new TestEvent(1L), new TestEvent(2L));

        List<Event> decoded =
                CoordinatorRpc.decodeJobEventsRequest(
                        CoordinatorRpc.encodeJobEventsRequest(events));
        Assertions.assertEquals(2, decoded.size());
        Assertions.assertEquals(1L, decoded.get(0).getCreatedTime());

        CoordinatorRpcService.register(dispatcher, server);
        CoordinatorRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CoordinatorRpc.REPORT_JOB_EVENTS,
                        CoordinatorRpc.encodeJobEventsRequest(events)));

        Mockito.verify(processor, Mockito.times(2)).process(Mockito.any(Event.class));
    }

    @Test
    void jobEventReportFailsWithoutAnEventProcessor() {
        CoordinatorRpcService.register(dispatcher, server);

        ClusterUnavailableException failure =
                Assertions.assertThrows(
                        ClusterUnavailableException.class,
                        () ->
                                dispatcher.invoke(
                                        CoordinatorRpc.REPORT_JOB_EVENTS,
                                        CoordinatorRpc.encodeJobEventsRequest(
                                                Arrays.asList(new TestEvent(1L)))));

        Assertions.assertTrue(failure.getMessage().contains("no event processor"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void metricsSnapshotRoundTripAndReachTheServer() {
        Mockito.when(server.isRunning()).thenReturn(true);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 1, 3L), 0, 0);
        SeaTunnelMetricsContext context = new SeaTunnelMetricsContext();
        context.counter("records").inc(5);
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = new HashMap<>();
        snapshot.put(location, context);

        Map<TaskLocation, SeaTunnelMetricsContext> decoded =
                CoordinatorRpc.decodeMetricsSnapshotRequest(
                        CoordinatorRpc.encodeMetricsSnapshotRequest(snapshot));
        Assertions.assertEquals(1, decoded.size());
        Assertions.assertEquals(
                5L, decoded.values().iterator().next().counter("records").getCount());

        CoordinatorRpcService.register(dispatcher, server);
        CoordinatorRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CoordinatorRpc.REPORT_METRICS,
                        CoordinatorRpc.encodeMetricsSnapshotRequest(snapshot)));

        ArgumentCaptor<Map<TaskLocation, SeaTunnelMetricsContext>> captor =
                ArgumentCaptor.forClass(Map.class);
        Mockito.verify(server).updateMetrics(captor.capture());
        Map<TaskLocation, SeaTunnelMetricsContext> received = captor.getValue();
        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(
                5L, received.values().iterator().next().counter("records").getCount());
    }

    @Test
    void metricsSnapshotIsDroppedWhileTheServerStops() {
        Mockito.when(server.isRunning()).thenReturn(false);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 1, 3L), 0, 0);
        SeaTunnelMetricsContext context = new SeaTunnelMetricsContext();
        context.counter("records").inc(5);
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = new HashMap<>();
        snapshot.put(location, context);
        CoordinatorRpcService.register(dispatcher, server);

        CoordinatorRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CoordinatorRpc.REPORT_METRICS,
                        CoordinatorRpc.encodeMetricsSnapshotRequest(snapshot)));

        Mockito.verify(server, Mockito.never()).updateMetrics(Mockito.anyMap());
    }

    @Test
    void jobStatusHandlerAnswersFromTheCoordinator() {
        CoordinatorRpcService.register(dispatcher, server);
        Mockito.when(coordinatorService.getJobStatus(42L)).thenReturn(JobStatus.RUNNING);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.JOB_STATUS, CoordinatorRpc.encodeJobStatusRequest(42L));

        Assertions.assertEquals(
                JobStatus.RUNNING.ordinal(), CoordinatorRpc.decodeJobStatusResponse(response));
        Mockito.verify(coordinatorService).getJobStatus(42L);
    }

    @Test
    void jobStatusHandlerResolvesTheCoordinatorOnEveryCall() {
        CoordinatorRpcService.register(dispatcher, server);
        CoordinatorService replacement = Mockito.mock(CoordinatorService.class);
        Mockito.when(coordinatorService.getJobStatus(1L)).thenReturn(JobStatus.CREATED);
        Mockito.when(replacement.getJobStatus(1L)).thenReturn(JobStatus.DOING_SAVEPOINT);
        Mockito.when(server.getCoordinatorService()).thenReturn(replacement);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.JOB_STATUS, CoordinatorRpc.encodeJobStatusRequest(1L));

        Assertions.assertEquals(
                JobStatus.DOING_SAVEPOINT.ordinal(),
                CoordinatorRpc.decodeJobStatusResponse(response));
    }

    @Test
    void httpPortHandlerAnswersFromTheServer() {
        CoordinatorRpcService.register(dispatcher, server);
        Mockito.when(server.getHttpPort()).thenReturn(18085);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.NODE_HTTP_PORT, CoordinatorRpc.encodeNodeHttpPortRequest());

        Assertions.assertEquals(18085, CoordinatorRpc.decodeNodeHttpPortResponse(response));
    }

    @Test
    void jobDetailHandlerAnswersFromTheJobHistoryService() {
        JobHistoryService historyService = Mockito.mock(JobHistoryService.class);
        Mockito.when(coordinatorService.getJobHistoryService()).thenReturn(historyService);
        Mockito.when(historyService.getJobDetailStateAsString(9L)).thenReturn("{\"jobId\":9}");
        CoordinatorRpcService.register(dispatcher, server);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.JOB_DETAIL_STATUS,
                        CoordinatorRpc.encodeJobDetailStatusRequest(9L));

        Assertions.assertEquals("{\"jobId\":9}", CoordinatorRpc.decodeTextResponse(response));
    }

    @Test
    void jobHistoryHandlerAnswersFromTheJobHistoryService() {
        JobHistoryService historyService = Mockito.mock(JobHistoryService.class);
        Mockito.when(coordinatorService.getJobHistoryService()).thenReturn(historyService);
        Mockito.when(historyService.listAllJob()).thenReturn("[]");
        CoordinatorRpcService.register(dispatcher, server);

        byte[] response =
                dispatcher.invoke(CoordinatorRpc.JOB_HISTORY, CoordinatorRpc.encodeEmptyRequest());

        Assertions.assertEquals("[]", CoordinatorRpc.decodeTextResponse(response));
    }

    @Test
    void healthMetricsHandlerAnswersFromTheHealthMonitor() {
        SeaTunnelHealthMonitor monitor = Mockito.mock(SeaTunnelHealthMonitor.class);
        SeaTunnelHealthMonitor.SeaTunnelHealthMetrics metrics =
                Mockito.mock(SeaTunnelHealthMonitor.SeaTunnelHealthMetrics.class);
        Mockito.when(server.getSeaTunnelHealthMonitor()).thenReturn(monitor);
        Mockito.when(monitor.getHealthMetrics()).thenReturn(metrics);
        Mockito.when(metrics.render()).thenReturn("heap=ok");
        CoordinatorRpcService.register(dispatcher, server);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.HEALTH_METRICS, CoordinatorRpc.encodeEmptyRequest());

        Assertions.assertEquals("heap=ok", CoordinatorRpc.decodeTextResponse(response));
    }

    @Test
    void printMessageHandlerAnswersFromTheServer() {
        Mockito.when(server.printMessage("ping")).thenReturn("pong");
        CoordinatorRpcService.register(dispatcher, server);

        byte[] response =
                dispatcher.invoke(
                        CoordinatorRpc.PRINT_MESSAGE, CoordinatorRpc.encodeMessageRequest("ping"));

        Assertions.assertEquals("pong", CoordinatorRpc.decodeTextResponse(response));
    }

    @Test
    void malformedRequestFailsWithoutReachingTheCoordinator() {
        CoordinatorRpcService.register(dispatcher, server);

        Assertions.assertThrows(
                ClusterException.class,
                () -> dispatcher.invoke(CoordinatorRpc.JOB_STATUS, new byte[] {0x00}));
        Mockito.verifyNoInteractions(coordinatorService);
    }

    @Test
    void unregisterRemovesBothMethods() {
        CoordinatorRpcService.register(dispatcher, server);

        CoordinatorRpcService.unregister(dispatcher);

        Assertions.assertTrue(dispatcher.methods().isEmpty());
    }

    private static final class TestEvent implements Event {

        private static final long serialVersionUID = 1L;
        private final long createdTime;
        private String jobId;

        private TestEvent(long createdTime) {
            this.createdTime = createdTime;
        }

        @Override
        public long getCreatedTime() {
            return createdTime;
        }

        @Override
        public void setJobId(String jobId) {
            this.jobId = jobId;
        }

        @Override
        public String getJobId() {
            return jobId;
        }

        @Override
        public EventType getEventType() {
            return EventType.JOB_STATUS;
        }
    }
}
