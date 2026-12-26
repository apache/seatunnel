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

package org.apache.seatunnel.engine.server.rest.servlet;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.NodeExtension;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.observability.GetRealtimeMetricsOperation;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.spi.exception.TargetNotMemberException;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import com.hazelcast.spi.impl.operationservice.impl.OperationServiceImpl;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RealtimeMetricsServletTest {

    @Test
    void shouldForwardNonMasterRequestsToMaster() throws Exception {
        Address masterAddress = new Address("127.0.0.1", 5801);
        NodeEngineImpl nodeEngine = mockNodeEngine(false, null, masterAddress);
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        InvocationBuilder invocationBuilder = mock(InvocationBuilder.class);
        @SuppressWarnings("unchecked")
        InvocationFuture<Object> future = mock(InvocationFuture.class);

        when(nodeEngine.getOperationService()).thenReturn(operationService);
        when(operationService.createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), any(Operation.class), eq(masterAddress)))
                .thenReturn(invocationBuilder);
        when(invocationBuilder.setAsync()).thenReturn(invocationBuilder);
        when(invocationBuilder.invoke()).thenReturn(future);

        Map<String, Object> expectedEdges = new HashMap<>();
        expectedEdges.put("bucketMs", 5000L);
        expectedEdges.put("edges", Collections.emptyList());
        when(future.get(anyLong(), eq(TimeUnit.MILLISECONDS))).thenReturn(expectedEdges);

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getPathInfo()).thenReturn("/jobs/42/edges");
        when(request.getParameter("windowMs")).thenReturn("60000");

        HttpServletResponse response = mock(HttpServletResponse.class);
        StringWriter output = new StringWriter();
        when(response.getWriter()).thenReturn(new PrintWriter(output));

        new RealtimeMetricsServlet(nodeEngine).doGet(request, response);

        ArgumentCaptor<Operation> opCaptor = ArgumentCaptor.forClass(Operation.class);
        verify(operationService)
                .createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), opCaptor.capture(), eq(masterAddress));
        GetRealtimeMetricsOperation sent =
                assertInstanceOf(GetRealtimeMetricsOperation.class, opCaptor.getValue());
        assertEquals(RealtimeMetricsService.ENDPOINT_EDGES, sent.getEndpoint());
        assertEquals(42L, sent.getJobId());
        assertEquals(60000L, sent.getWindowMs());
        assertTrue(output.toString().contains("\"bucketMs\":5000"));
        verify(response, never()).sendError(eq(HttpServletResponse.SC_NOT_FOUND), any());
    }

    @Test
    void shouldReturn503WhenNonMasterHasNoMasterAddress() throws Exception {
        NodeEngineImpl nodeEngine = mockNodeEngine(false, null, null);
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getPathInfo()).thenReturn("/jobs");
        HttpServletResponse response = mock(HttpServletResponse.class);

        new RealtimeMetricsServlet(nodeEngine).doGet(request, response);

        verify(response).sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "No master node");
    }

    @Test
    void shouldReturn503WhenMasterDisablesRealtimeMetricsOnBothMasterAndNonMaster()
            throws Exception {
        // Master local path
        NodeEngineImpl masterEngine = mockNodeEngine(true, null, new Address("127.0.0.1", 5801));
        HttpServletRequest masterRequest = mock(HttpServletRequest.class);
        when(masterRequest.getPathInfo()).thenReturn("/jobs");
        HttpServletResponse masterResponse = mock(HttpServletResponse.class);

        new RealtimeMetricsServlet(masterEngine).doGet(masterRequest, masterResponse);
        verify(masterResponse)
                .sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Realtime metrics disabled");

        // Non-master forwarded path returning null from disabled master
        Address masterAddress = new Address("127.0.0.1", 5801);
        NodeEngineImpl workerEngine = mockNodeEngine(false, null, masterAddress);
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        InvocationBuilder invocationBuilder = mock(InvocationBuilder.class);
        @SuppressWarnings("unchecked")
        InvocationFuture<Object> future = mock(InvocationFuture.class);
        when(workerEngine.getOperationService()).thenReturn(operationService);
        when(operationService.createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), any(Operation.class), eq(masterAddress)))
                .thenReturn(invocationBuilder);
        when(invocationBuilder.setAsync()).thenReturn(invocationBuilder);
        when(invocationBuilder.invoke()).thenReturn(future);
        when(future.get(anyLong(), eq(TimeUnit.MILLISECONDS))).thenReturn(null);

        HttpServletRequest workerRequest = mock(HttpServletRequest.class);
        when(workerRequest.getPathInfo()).thenReturn("/jobs");
        HttpServletResponse workerResponse = mock(HttpServletResponse.class);

        new RealtimeMetricsServlet(workerEngine).doGet(workerRequest, workerResponse);
        verify(workerResponse)
                .sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Realtime metrics disabled");
    }

    @Test
    void shouldValidatePathBeforeForwardingOnNonMaster() throws Exception {
        NodeEngineImpl workerEngine = mockNodeEngine(false, null, new Address("127.0.0.1", 5801));
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        when(workerEngine.getOperationService()).thenReturn(operationService);

        HttpServletRequest badJobIdReq = mock(HttpServletRequest.class);
        when(badJobIdReq.getPathInfo()).thenReturn("/jobs/not-a-number/edges");
        HttpServletResponse badJobIdResp = mock(HttpServletResponse.class);
        new RealtimeMetricsServlet(workerEngine).doGet(badJobIdReq, badJobIdResp);
        verify(badJobIdResp).sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid jobId");

        HttpServletRequest shortBadJobIdReq = mock(HttpServletRequest.class);
        when(shortBadJobIdReq.getPathInfo()).thenReturn("/jobs/not-a-number");
        HttpServletResponse shortBadJobIdResp = mock(HttpServletResponse.class);
        new RealtimeMetricsServlet(workerEngine).doGet(shortBadJobIdReq, shortBadJobIdResp);
        verify(shortBadJobIdResp).sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid jobId");

        HttpServletRequest unknownReq = mock(HttpServletRequest.class);
        when(unknownReq.getPathInfo()).thenReturn("/jobs/42/unknown");
        HttpServletResponse unknownResp = mock(HttpServletResponse.class);
        new RealtimeMetricsServlet(workerEngine).doGet(unknownReq, unknownResp);
        verify(unknownResp).sendError(HttpServletResponse.SC_NOT_FOUND, "Unsupported endpoint");

        verify(operationService, never()).createInvocationBuilder(any(), any(), any());
    }

    @Test
    void shouldServeLocallyOnMasterWithWindowClamping() throws Exception {
        RealtimeMetricsService service = mock(RealtimeMetricsService.class);
        long maxWindowMs = TimeUnit.MINUTES.toMillis(10);
        when(service.getJobVertices(99L, maxWindowMs))
                .thenReturn(Collections.singletonMap("enabled", true));
        NodeEngineImpl masterEngine = mockNodeEngine(true, service, new Address("127.0.0.1", 5801));

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getPathInfo()).thenReturn("/jobs/99/vertices");
        when(request.getParameter("windowMs")).thenReturn(String.valueOf(maxWindowMs * 2));

        HttpServletResponse response = mock(HttpServletResponse.class);
        StringWriter output = new StringWriter();
        when(response.getWriter()).thenReturn(new PrintWriter(output));

        new RealtimeMetricsServlet(masterEngine).doGet(request, response);

        verify(service).getJobVertices(99L, maxWindowMs);
        assertEquals("{\"enabled\":true}", output.toString());
    }

    @Test
    void shouldReturn503WhenForwardingHitsTransientMasterFailure() throws Exception {
        Address masterAddress = new Address("127.0.0.1", 5801);
        NodeEngineImpl workerEngine = mockNodeEngine(false, null, masterAddress);
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        InvocationBuilder invocationBuilder = mock(InvocationBuilder.class);
        @SuppressWarnings("unchecked")
        InvocationFuture<Object> future = mock(InvocationFuture.class);

        when(workerEngine.getOperationService()).thenReturn(operationService);
        when(operationService.createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), any(Operation.class), eq(masterAddress)))
                .thenReturn(invocationBuilder);
        when(invocationBuilder.setAsync()).thenReturn(invocationBuilder);
        when(invocationBuilder.invoke()).thenReturn(future);
        when(future.get(anyLong(), eq(TimeUnit.MILLISECONDS)))
                .thenThrow(new ExecutionException(new TargetNotMemberException("master left")));

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getPathInfo()).thenReturn("/jobs");
        HttpServletResponse response = mock(HttpServletResponse.class);

        new RealtimeMetricsServlet(workerEngine).doGet(request, response);
        verify(response)
                .sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Master node unavailable");

        // Non-transient runtime failures must propagate instead of being masked as 503.
        doThrow(new ExecutionException(new IllegalStateException("unexpected failure")))
                .when(future)
                .get(anyLong(), eq(TimeUnit.MILLISECONDS));
        HttpServletResponse failureResponse = mock(HttpServletResponse.class);
        assertThrows(
                IllegalStateException.class,
                () -> new RealtimeMetricsServlet(workerEngine).doGet(request, failureResponse));
    }

    @Test
    void shouldReturn503AndCancelWhenForwardedReadTimesOut() throws Exception {
        Address masterAddress = new Address("127.0.0.1", 5801);
        NodeEngineImpl workerEngine = mockNodeEngine(false, null, masterAddress);
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        InvocationBuilder invocationBuilder = mock(InvocationBuilder.class);
        @SuppressWarnings("unchecked")
        InvocationFuture<Object> future = mock(InvocationFuture.class);
        CompletableFuture<Object> incomplete = new CompletableFuture<>();

        when(workerEngine.getOperationService()).thenReturn(operationService);
        when(operationService.createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), any(Operation.class), eq(masterAddress)))
                .thenReturn(invocationBuilder);
        when(invocationBuilder.setAsync()).thenReturn(invocationBuilder);
        when(invocationBuilder.invoke()).thenReturn(future);
        when(future.get(anyLong(), any(TimeUnit.class)))
                .thenAnswer(inv -> incomplete.get(inv.getArgument(0), inv.getArgument(1)));
        when(future.cancel(anyBoolean())).thenAnswer(inv -> incomplete.cancel(inv.getArgument(0)));

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getPathInfo()).thenReturn("/jobs");
        HttpServletResponse response = mock(HttpServletResponse.class);

        long startNs = System.nanoTime();
        new RealtimeMetricsServlet(workerEngine, 50L).doGet(request, response);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

        verify(response)
                .sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Master node timed out");
        assertTrue(incomplete.isCancelled(), "timed-out future should be cancelled");
        assertTrue(elapsedMs < 2000L, "forwarded read should return near the configured deadline");
    }

    @Test
    void shouldReturn503AndRestoreInterruptWhenForwardedReadIsInterrupted() throws Exception {
        Address masterAddress = new Address("127.0.0.1", 5801);
        NodeEngineImpl workerEngine = mockNodeEngine(false, null, masterAddress);
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        InvocationBuilder invocationBuilder = mock(InvocationBuilder.class);
        @SuppressWarnings("unchecked")
        InvocationFuture<Object> future = mock(InvocationFuture.class);
        CompletableFuture<Object> incomplete = new CompletableFuture<>();

        when(workerEngine.getOperationService()).thenReturn(operationService);
        when(operationService.createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), any(Operation.class), eq(masterAddress)))
                .thenReturn(invocationBuilder);
        when(invocationBuilder.setAsync()).thenReturn(invocationBuilder);
        when(invocationBuilder.invoke()).thenReturn(future);
        when(future.get(anyLong(), any(TimeUnit.class)))
                .thenAnswer(inv -> incomplete.get(inv.getArgument(0), inv.getArgument(1)));
        when(future.cancel(anyBoolean())).thenAnswer(inv -> incomplete.cancel(inv.getArgument(0)));

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getPathInfo()).thenReturn("/jobs");
        HttpServletResponse response = mock(HttpServletResponse.class);

        Thread.currentThread().interrupt();
        try {
            new RealtimeMetricsServlet(workerEngine, 1000L).doGet(request, response);
            verify(response)
                    .sendError(
                            HttpServletResponse.SC_SERVICE_UNAVAILABLE,
                            "Master request interrupted");
            assertTrue(incomplete.isCancelled(), "interrupted future should be cancelled");
            assertTrue(
                    Thread.currentThread().isInterrupted(), "interrupt status should be preserved");
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void shouldExecuteAndSerializeGetRealtimeMetricsOperation() throws Exception {
        RealtimeMetricsService realService =
                new RealtimeMetricsService(
                        mock(NodeEngineImpl.class), mock(CoordinatorService.class));
        try {
            SeaTunnelServer enabledServer = mock(SeaTunnelServer.class);
            when(enabledServer.getRealtimeMetricsService()).thenReturn(realService);

            Map<String, Object> jobsResult =
                    GetRealtimeMetricsOperation.executeOnMaster(
                            enabledServer, RealtimeMetricsService.ENDPOINT_JOBS, -1L, -1L);
            assertTrue(jobsResult.containsKey("jobs"));
            assertTrue(jobsResult.containsKey("collector"));

            Map<String, Object> emptyEdgesResult =
                    GetRealtimeMetricsOperation.executeOnMaster(
                            enabledServer, RealtimeMetricsService.ENDPOINT_EDGES, 999L, 60000L);
            assertTrue(emptyEdgesResult.isEmpty());

            Map<String, Object> emptyVerticesResult =
                    GetRealtimeMetricsOperation.executeOnMaster(
                            enabledServer, RealtimeMetricsService.ENDPOINT_VERTICES, 999L, 60000L);
            assertTrue(emptyVerticesResult.isEmpty());

            assertEquals(
                    Collections.emptyMap(),
                    GetRealtimeMetricsOperation.executeOnMaster(enabledServer, null, -1L, -1L));

            SeaTunnelServer disabledServer = mock(SeaTunnelServer.class);
            when(disabledServer.getRealtimeMetricsService()).thenReturn(null);
            assertNull(
                    GetRealtimeMetricsOperation.executeOnMaster(
                            disabledServer, RealtimeMetricsService.ENDPOINT_JOBS, -1L, -1L));

            // Round-trip via Hazelcast IdentifiedDataSerializable SPI discovery
            InternalSerializationService serializationService =
                    new DefaultSerializationServiceBuilder().build();
            GetRealtimeMetricsOperation original =
                    new GetRealtimeMetricsOperation(
                            RealtimeMetricsService.ENDPOINT_VERTICES, 777L, 120000L);
            Data serialized = serializationService.toData(original);
            GetRealtimeMetricsOperation deserialized = serializationService.toObject(serialized);

            assertEquals(ResourceDataSerializerHook.FACTORY_ID, deserialized.getFactoryId());
            assertEquals(
                    ResourceDataSerializerHook.GET_REALTIME_METRICS_TYPE,
                    deserialized.getClassId());
            assertEquals(RealtimeMetricsService.ENDPOINT_VERTICES, deserialized.getEndpoint());
            assertEquals(777L, deserialized.getJobId());
            assertEquals(120000L, deserialized.getWindowMs());

            for (Map<String, Object> payload :
                    new Map[] {
                        jobsResult,
                        emptyEdgesResult,
                        emptyVerticesResult,
                        emptyPayloadWithEmptyList()
                    }) {
                Data serializedPayload = serializationService.toData(payload);
                Map<String, Object> deserializedPayload =
                        serializationService.toObject(serializedPayload);
                assertEquals(payload, deserializedPayload);
            }
        } finally {
            realService.shutdown();
        }
    }

    private static Map<String, Object> emptyPayloadWithEmptyList() {
        Map<String, Object> resp = new HashMap<>();
        resp.put("enabled", true);
        resp.put("bucketMs", 5000L);
        resp.put("edges", Collections.emptyList());
        return resp;
    }

    private static NodeEngineImpl mockNodeEngine(
            boolean isMaster,
            RealtimeMetricsService realtimeMetricsService,
            Address masterAddress) {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        Node node = mock(Node.class);
        NodeExtension nodeExtension = mock(NodeExtension.class);
        SeaTunnelServer seaTunnelServer = mock(SeaTunnelServer.class);

        when(nodeEngine.getNode()).thenReturn(node);
        when(nodeEngine.getMasterAddress()).thenReturn(masterAddress);
        when(node.getNodeExtension()).thenReturn(nodeExtension);
        when(nodeExtension.getSeaTunnelServer()).thenReturn(seaTunnelServer);
        when(seaTunnelServer.isMasterNode()).thenReturn(isMaster);
        when(seaTunnelServer.getRealtimeMetricsService()).thenReturn(realtimeMetricsService);
        return nodeEngine;
    }
}
