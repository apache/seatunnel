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

package org.apache.seatunnel.engine.server.rest.filter;

import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.sun.net.httpserver.HttpServer;

import javax.servlet.FilterChain;
import javax.servlet.ReadListener;
import javax.servlet.ServletInputStream;
import javax.servlet.ServletOutputStream;
import javax.servlet.WriteListener;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CoordinatorForwardingFilterTest {

    private HttpServer leader;
    private int leaderPort;
    private final AtomicReference<String> receivedPath = new AtomicReference<>();
    private final AtomicReference<String> receivedQuery = new AtomicReference<>();
    private final AtomicReference<String> receivedMethod = new AtomicReference<>();
    private final AtomicReference<String> receivedAuthorization = new AtomicReference<>();

    @BeforeEach
    void startLeader() throws Exception {
        leader = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        leader.createContext(
                "/api/overview",
                exchange -> {
                    receivedPath.set(exchange.getRequestURI().getPath());
                    receivedQuery.set(exchange.getRequestURI().getQuery());
                    receivedMethod.set(exchange.getRequestMethod());
                    receivedAuthorization.set(
                            exchange.getRequestHeaders().getFirst("Authorization"));
                    byte[] body = "{\"runningJobs\":\"0\"}".getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                });
        leader.createContext(
                "/api/logs",
                exchange -> {
                    receivedPath.set(exchange.getRequestURI().getPath());
                    byte[] body = "[]".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                });
        leader.start();
        leaderPort = leader.getAddress().getPort();
    }

    @AfterEach
    void stopLeader() {
        if (leader != null) {
            leader.stop(0);
        }
    }

    @Test
    void forwardsCoordinatorPathsToTheLeaderDiscoveredOverRpc() throws Exception {
        RestNodeContext context = quorumFollower(new Address("127.0.0.1", 6001));

        HttpConfig httpConfig = new HttpConfig();
        httpConfig.setContextPath("/api");
        // Deliberately wrong: the filter must use the leader's bound port, not this one.
        httpConfig.setPort(1);

        HttpServletRequest request = coordinatorRequest("/api/overview", "tags=env:prod");
        HttpServletResponse response = servletResponse();
        RecordingServletOutputStream output =
                (RecordingServletOutputStream) response.getOutputStream();
        FilterChain chain = mock(FilterChain.class);

        new CoordinatorForwardingFilter(context, httpConfig).doFilter(request, response, chain);

        verify(response).setStatus(200);
        verify(chain, never()).doFilter(request, response);
        assertEquals("{\"runningJobs\":\"0\"}", output.text());
        assertEquals("/api/overview", receivedPath.get());
        assertEquals("tags=env:prod", receivedQuery.get());
        assertEquals("GET", receivedMethod.get());
        assertEquals("Bearer token", receivedAuthorization.get());
    }

    @Test
    void followsTheNewLeaderAfterTheElectionMovesTheDirectory() throws Exception {
        HttpServer replacement = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicReference<String> replacementPath = new AtomicReference<>();
        replacement.createContext(
                "/api/overview",
                exchange -> {
                    replacementPath.set(exchange.getRequestURI().getPath());
                    byte[] body = "{\"leader\":\"new\"}".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                });
        replacement.start();
        try {
            Address firstLeader = new Address("127.0.0.1", 6001);
            Address secondLeader = new Address("127.0.0.1", 6003);
            AtomicReference<Address> leader = new AtomicReference<>(firstLeader);
            RestNodeContext context = mock(RestNodeContext.class);
            when(context.isHazelcast()).thenReturn(false);
            when(context.isCoordinator()).thenReturn(false);
            when(context.localAddress()).thenReturn(new Address("127.0.0.1", 6002));
            when(context.masterAddress()).thenAnswer(invocation -> leader.get());
            when(context.nodeHttpPort(firstLeader)).thenReturn(leaderPort);
            when(context.nodeHttpPort(secondLeader)).thenReturn(replacement.getAddress().getPort());

            CoordinatorForwardingFilter filter =
                    new CoordinatorForwardingFilter(context, contextConfig());

            HttpServletResponse firstResponse = servletResponse();
            filter.doFilter(
                    coordinatorRequest("/api/overview", null),
                    firstResponse,
                    mock(FilterChain.class));
            assertEquals("/api/overview", receivedPath.get());
            assertEquals(
                    "{\"runningJobs\":\"0\"}",
                    ((RecordingServletOutputStream) firstResponse.getOutputStream()).text());

            // The directory now names the elected replacement; the next request must not be sent
            // to the node that used to lead.
            leader.set(secondLeader);
            HttpServletResponse secondResponse = servletResponse();
            filter.doFilter(
                    coordinatorRequest("/api/overview", null),
                    secondResponse,
                    mock(FilterChain.class));
            assertEquals("/api/overview", replacementPath.get());
            assertEquals(
                    "{\"leader\":\"new\"}",
                    ((RecordingServletOutputStream) secondResponse.getOutputStream()).text());
        } finally {
            replacement.stop(0);
        }
    }

    @Test
    void forwardsTheClusterWideLogListingToTheLeader() throws Exception {
        RestNodeContext context = quorumFollower(new Address("127.0.0.1", 6001));
        HttpServletResponse response = servletResponse();
        FilterChain chain = mock(FilterChain.class);

        new CoordinatorForwardingFilter(context, contextConfig())
                .doFilter(coordinatorRequest("/api/logs", null), response, chain);

        verify(chain, never())
                .doFilter(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        verify(response).setStatus(200);
        assertEquals("/api/logs", receivedPath.get());
        assertEquals("[]", ((RecordingServletOutputStream) response.getOutputStream()).text());
    }

    @Test
    void answersNodeLocalPathsOnTheFollower() throws Exception {
        RestNodeContext context = quorumFollower(new Address("127.0.0.1", 6001));

        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn("/api/logs/seatunnel.log");
        HttpServletResponse response = mock(HttpServletResponse.class);
        FilterChain chain = mock(FilterChain.class);

        new CoordinatorForwardingFilter(context, contextConfig())
                .doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
        verify(response, never()).setStatus(anyInt());
    }

    @Test
    void returns503WhenNoLeaderIsElected() throws Exception {
        RestNodeContext context = quorumFollower(null);
        HttpServletResponse response = mock(HttpServletResponse.class);

        new CoordinatorForwardingFilter(context, contextConfig())
                .doFilter(
                        coordinatorRequest("/api/overview", null),
                        response,
                        mock(FilterChain.class));

        verify(response).sendError(anyInt(), org.mockito.ArgumentMatchers.contains("No quorum"));
    }

    @Test
    void neverForwardsBackToItself() throws Exception {
        Address self = new Address("127.0.0.1", 6002);
        RestNodeContext context = quorumFollower(self);
        HttpServletResponse response = mock(HttpServletResponse.class);

        new CoordinatorForwardingFilter(context, contextConfig())
                .doFilter(
                        coordinatorRequest("/api/overview", null),
                        response,
                        mock(FilterChain.class));

        verify(response).sendError(anyInt(), org.mockito.ArgumentMatchers.contains("No quorum"));
        assertNull(receivedPath.get());
    }

    private HttpConfig contextConfig() {
        HttpConfig httpConfig = new HttpConfig();
        httpConfig.setContextPath("/api");
        return httpConfig;
    }

    private RestNodeContext quorumFollower(Address leaderAddress) throws Exception {
        RestNodeContext context = mock(RestNodeContext.class);
        when(context.isHazelcast()).thenReturn(false);
        when(context.isCoordinator()).thenReturn(false);
        when(context.masterAddress()).thenReturn(leaderAddress);
        when(context.localAddress()).thenReturn(new Address("127.0.0.1", 6002));
        if (leaderAddress != null) {
            when(context.nodeHttpPort(leaderAddress)).thenReturn(leaderPort);
        }
        return context;
    }

    private HttpServletRequest coordinatorRequest(String uri, String query) throws Exception {
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRequestURI()).thenReturn(uri);
        when(request.getMethod()).thenReturn("GET");
        when(request.getQueryString()).thenReturn(query);
        when(request.getHeader("Authorization")).thenReturn("Bearer token");
        when(request.getContentType()).thenReturn(null);
        when(request.getInputStream()).thenReturn(new EmptyServletInputStream());
        return request;
    }

    private HttpServletResponse servletResponse() throws Exception {
        HttpServletResponse response = mock(HttpServletResponse.class);
        when(response.getOutputStream()).thenReturn(new RecordingServletOutputStream());
        when(response.isCommitted()).thenReturn(false);
        return response;
    }

    private static final class EmptyServletInputStream extends ServletInputStream {

        @Override
        public int read() {
            return -1;
        }

        @Override
        public boolean isFinished() {
            return true;
        }

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setReadListener(ReadListener readListener) {}
    }

    private static final class RecordingServletOutputStream extends ServletOutputStream {

        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setWriteListener(WriteListener writeListener) {}

        @Override
        public void write(int value) {
            buffer.write(value);
        }

        String text() {
            return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
        }
    }
}
