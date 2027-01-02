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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionEventType;
import org.apache.seatunnel.engine.server.rest.filter.ExceptionHandlingFilter;
import org.apache.seatunnel.engine.server.rest.servlet.ElectionHistoryServlet;
import org.apache.seatunnel.engine.server.rest.servlet.ElectionOverviewServlet;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.cluster.impl.ClusterServiceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.FilterConfig;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ElectionMonitorRestServiceTest {

    private static ElectionMonitorRestService serviceReturning(
            ElectionMonitorService monitorService) {
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        when(server.getElectionMonitorService()).thenReturn(monitorService);
        return new ElectionMonitorRestService(mock(NodeEngineImpl.class)) {
            @Override
            protected SeaTunnelServer getSeaTunnelServer(boolean shouldBeMaster) {
                Assertions.assertFalse(
                        shouldBeMaster,
                        "Election REST endpoint must query the local member without master forwarding");
                return server;
            }
        };
    }

    private static Set<Member> mockClusterMembers(int masters, int workers) {
        Set<Member> members = new LinkedHashSet<>();
        for (int i = 0; i < masters; i++) {
            Member member = mock(Member.class);
            when(member.isLiteMember()).thenReturn(false);
            members.add(member);
        }
        for (int i = 0; i < workers; i++) {
            Member member = mock(Member.class);
            when(member.isLiteMember()).thenReturn(true);
            members.add(member);
        }
        return members;
    }

    @Test
    public void testOverviewAndHistoryJsonShape() throws Exception {
        Node node = mock(Node.class);
        ClusterServiceImpl clusterService = mock(ClusterServiceImpl.class);
        Address masterAddr = new Address("10.0.0.1", 5801);
        Set<Member> members = mockClusterMembers(3, 2);
        when(node.getClusterService()).thenReturn(clusterService);
        when(clusterService.getMembers()).thenReturn(members);
        when(node.getMasterAddress()).thenReturn(masterAddr);
        when(node.isMaster()).thenReturn(true);

        ElectionMonitorService monitorService = new ElectionMonitorService(node, () -> true);
        long gen = monitorService.onActivationStarted(1_000L);
        monitorService.onActivationCompleted(gen, 1_000L, 1_320L);
        monitorService.onJobRestoreStarted(gen, 1_325L);
        monitorService.onJobRestoreCompleted(gen, 1_325L, 2_000L, 4, 0);

        ElectionMonitorRestService restService = serviceReturning(monitorService);
        JsonObject overview = restService.getOverview();

        Assertions.assertEquals(
                Arrays.asList(
                        "generatedAt",
                        "activeMasterCount",
                        "totalMasterCount",
                        "coordinatorActive",
                        "masterAddress",
                        "masterChanges",
                        "latestActivation",
                        "latestJobRestore",
                        "inProgress",
                        "history"),
                overview.names());
        Assertions.assertTrue(overview.getLong("generatedAt", 0L) > 0L);
        Assertions.assertEquals(1, overview.getInt("activeMasterCount", -1));
        Assertions.assertEquals(3, overview.getInt("totalMasterCount", -1));
        Assertions.assertTrue(overview.getBoolean("coordinatorActive", false));
        Assertions.assertEquals("10.0.0.1:5801", overview.getString("masterAddress", null));
        Assertions.assertEquals(0L, overview.getLong("masterChanges", -1L));

        JsonObject latestActivation = overview.get("latestActivation").asObject();
        Assertions.assertEquals("SUCCEEDED", latestActivation.getString("status", null));
        Assertions.assertEquals(1_000L, latestActivation.getLong("startTimestamp", -1L));
        Assertions.assertEquals(1_320L, latestActivation.getLong("completedTimestamp", -1L));
        Assertions.assertEquals(320L, latestActivation.getLong("durationMillis", -1L));

        JsonObject latestJobRestore = overview.get("latestJobRestore").asObject();
        Assertions.assertEquals("COMPLETED", latestJobRestore.getString("status", null));
        Assertions.assertEquals(675L, latestJobRestore.getLong("durationMillis", -1L));
        Assertions.assertEquals(4, latestJobRestore.getInt("restoredJobCount", -1));
        Assertions.assertEquals(0, latestJobRestore.getInt("failedJobCount", -1));

        JsonObject inProgress = overview.get("inProgress").asObject();
        Assertions.assertFalse(inProgress.getBoolean("activating", true));
        Assertions.assertFalse(inProgress.getBoolean("jobRestoring", true));

        JsonArray history = restService.getHistory(10, null);
        Assertions.assertEquals(2, history.size());
        Assertions.assertEquals(
                "JOB_RESTORE_COMPLETED", history.get(0).asObject().getString("eventType", null));
        Assertions.assertEquals(
                "ACTIVATION_SUCCEEDED", history.get(1).asObject().getString("eventType", null));

        JsonArray filtered = restService.getHistory(10, ElectionEventType.ACTIVATION_SUCCEEDED);
        Assertions.assertEquals(1, filtered.size());
    }

    @Test
    public void testReturnsEmptyPayloadWhenMonitorServiceUnavailable() {
        ElectionMonitorRestService restService = serviceReturning(null);
        Assertions.assertTrue(restService.getOverview().isEmpty());
        Assertions.assertTrue(restService.getHistory(20, null).isEmpty());
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> restService.getHistory(0, null));
    }

    @Test
    public void testServletsParseParametersAndWriteJson() throws Exception {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        Node node = mock(Node.class);
        org.apache.seatunnel.engine.server.NodeExtension nodeExtension =
                mock(org.apache.seatunnel.engine.server.NodeExtension.class);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        ClusterServiceImpl clusterService = mock(ClusterServiceImpl.class);
        Address masterAddr = new Address("10.0.0.1", 5801);

        when(nodeEngine.getNode()).thenReturn(node);
        when(node.getNodeExtension()).thenReturn(nodeExtension);
        when(nodeExtension.getSeaTunnelServer()).thenReturn(server);
        Set<Member> members = mockClusterMembers(3, 1);
        when(node.getClusterService()).thenReturn(clusterService);
        when(clusterService.getMembers()).thenReturn(members);
        when(node.getMasterAddress()).thenReturn(masterAddr);
        when(node.isMaster()).thenReturn(true);

        ElectionMonitorService monitorService = new ElectionMonitorService(node, () -> true);
        String sensitiveMarker = "SENSITIVE_CONNECTOR_CREDENTIAL_MARKER_9911";
        long gen1 = monitorService.onActivationStarted(1_000L);
        monitorService.onActivationFailed(
                gen1,
                1_000L,
                1_100L,
                new IllegalStateException("jdbc:postgresql://secret/db?pwd=" + sensitiveMarker));
        long gen2 = monitorService.onActivationStarted(1_150L);
        monitorService.onActivationCompleted(gen2, 1_150L, 1_200L);
        monitorService.onSteppedDown(2_000L);
        when(server.getElectionMonitorService()).thenReturn(monitorService);

        // Overview servlet
        HttpServletRequest overviewReq = mock(HttpServletRequest.class);
        HttpServletResponse overviewResp = mock(HttpServletResponse.class);
        when(overviewReq.getMethod()).thenReturn("GET");
        StringWriter overviewWriter = new StringWriter();
        when(overviewResp.getWriter()).thenReturn(new PrintWriter(overviewWriter));
        new ElectionOverviewServlet(nodeEngine).service(overviewReq, overviewResp);
        String overviewPayload = overviewWriter.toString();
        Assertions.assertFalse(
                overviewPayload.contains(sensitiveMarker),
                "REST overview must not expose raw exception details");
        JsonObject overviewJson = Json.parse(overviewPayload).asObject();
        Assertions.assertTrue(overviewJson.getLong("generatedAt", 0L) > 0L);
        Assertions.assertEquals(1, overviewJson.getInt("activeMasterCount", -1));
        Assertions.assertEquals(3, overviewJson.getInt("totalMasterCount", -1));
        Assertions.assertTrue(overviewJson.getBoolean("coordinatorActive", false));

        // History servlet with eventType & limit, plus Turkish locale safety for 'i' -> 'I'
        ElectionHistoryServlet historyServlet = new ElectionHistoryServlet(nodeEngine);
        Locale previousLocale = Locale.getDefault();
        try {
            Locale.setDefault(new Locale("tr", "TR"));
            HttpServletRequest historyReq = mock(HttpServletRequest.class);
            HttpServletResponse historyResp = mock(HttpServletResponse.class);
            when(historyReq.getMethod()).thenReturn("GET");
            when(historyReq.getParameter("limit")).thenReturn(" 1 ");
            when(historyReq.getParameter("eventType")).thenReturn(" activation_failed ");
            StringWriter historyWriter = new StringWriter();
            when(historyResp.getWriter()).thenReturn(new PrintWriter(historyWriter));
            historyServlet.service(historyReq, historyResp);
            String historyPayload = historyWriter.toString();
            Assertions.assertFalse(
                    historyPayload.contains(sensitiveMarker),
                    "REST history must not expose raw exception details");
            JsonArray historyJson = Json.parse(historyPayload).asArray();
            Assertions.assertEquals(1, historyJson.size());
            JsonObject failedEvent = historyJson.get(0).asObject();
            Assertions.assertEquals("ACTIVATION_FAILED", failedEvent.getString("eventType", null));
            Assertions.assertEquals("INTERNAL_ERROR", failedEvent.getString("failureCode", null));
            Assertions.assertNotNull(failedEvent.getString("failureReason", null));
        } finally {
            Locale.setDefault(previousLocale);
        }

        // Blank limit/eventType fall back to defaults
        HttpServletRequest blankReq = mock(HttpServletRequest.class);
        HttpServletResponse blankResp = mock(HttpServletResponse.class);
        when(blankReq.getMethod()).thenReturn("GET");
        when(blankReq.getParameter("limit")).thenReturn("  ");
        when(blankReq.getParameter("eventType")).thenReturn("  ");
        StringWriter blankWriter = new StringWriter();
        when(blankResp.getWriter()).thenReturn(new PrintWriter(blankWriter));
        historyServlet.service(blankReq, blankResp);
        Assertions.assertEquals(3, Json.parse(blankWriter.toString()).asArray().size());

        // Invalid limit and eventType map to HTTP 400 through ExceptionHandlingFilter
        ExceptionHandlingFilter filter = new ExceptionHandlingFilter();
        filter.init(mock(FilterConfig.class));
        assertBadRequest(filter, historyServlet, "abc", null);
        assertBadRequest(filter, historyServlet, "0", null);
        assertBadRequest(filter, historyServlet, "-1", null);
        assertBadRequest(filter, historyServlet, "10", "INVALID_TYPE");
    }

    private static void assertBadRequest(
            ExceptionHandlingFilter filter,
            ElectionHistoryServlet servlet,
            String limit,
            String eventType)
            throws Exception {
        HttpServletRequest req = mock(HttpServletRequest.class);
        HttpServletResponse resp = mock(HttpServletResponse.class);
        when(req.getMethod()).thenReturn("GET");
        when(req.getParameter("limit")).thenReturn(limit);
        when(req.getParameter("eventType")).thenReturn(eventType);
        StringWriter writer = new StringWriter();
        when(resp.getWriter()).thenReturn(new PrintWriter(writer));

        filter.doFilter(req, resp, servlet::service);

        verify(resp).setStatus(HttpServletResponse.SC_BAD_REQUEST);
        JsonObject errJson = Json.parse(writer.toString()).asObject();
        Assertions.assertEquals("fail", errJson.getString("status", null));
    }
}
