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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.FilterConfig;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/**
 * Forwards coordinator-bound REST requests from a quorum follower to the leader.
 *
 * <p>A follower controller keeps only what workers reported to it, and job reads are served from
 * the leader's in-memory coordinator state. Rather than duplicating every REST read as an RPC
 * frame, the follower replays the request against the leader's REST endpoint, so paths and response
 * bodies stay identical wherever a client lands. Node-local endpoints (logs, thread dumps, local
 * metrics, logger levels) are answered by the controller the client called.
 */
public final class CoordinatorForwardingFilter implements Filter {

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorForwardingFilter.class);

    private static final int CONNECT_TIMEOUT_MS = 5000;
    private static final int READ_TIMEOUT_MS = 30000;

    /**
     * Paths whose answer is the cluster-wide log listing.
     *
     * <p>Only the bare listing is forwarded: a request for one log file below {@code /logs} must
     * still be read from the node the client called, because every node writes its own directory.
     */
    private static final List<String> COORDINATOR_EXACT_PATHS = Arrays.asList("/logs");

    /** Paths whose answer must come from the active coordinator. */
    private static final List<String> COORDINATOR_PATHS =
            Arrays.asList(
                    "/overview",
                    "/running-jobs",
                    "/pending-jobs",
                    "/finished-jobs",
                    "/job-info",
                    "/running-job",
                    "/submit-job",
                    "/submit-jobs",
                    "/stop-job",
                    "/stop-jobs",
                    "/resource/workers",
                    "/jobs/checkpoints",
                    "/metrics/realtime",
                    "/trace/task-mapping");

    private final RestNodeContext nodeContext;
    private final HttpConfig httpConfig;

    public CoordinatorForwardingFilter(RestNodeContext nodeContext, HttpConfig httpConfig) {
        this.nodeContext = nodeContext;
        this.httpConfig = httpConfig;
    }

    @Override
    public void init(FilterConfig filterConfig) {}

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        if (!(request instanceof HttpServletRequest)
                || !(response instanceof HttpServletResponse)
                || nodeContext.isHazelcast()
                || nodeContext.isCoordinator()) {
            chain.doFilter(request, response);
            return;
        }

        HttpServletRequest httpRequest = (HttpServletRequest) request;
        String path = requestPath(httpRequest);
        if (!requiresCoordinator(path)) {
            chain.doFilter(request, response);
            return;
        }

        HttpServletResponse httpResponse = (HttpServletResponse) response;
        String leaderHost = leaderHost();
        if (leaderHost == null || isSelfLeader()) {
            // A follower whose directory still names itself must not forward back to itself.
            httpResponse.sendError(
                    HttpServletResponse.SC_SERVICE_UNAVAILABLE,
                    "No quorum coordinator is elected yet; retry when a leader is ready");
            return;
        }
        forward(httpRequest, httpResponse, leaderHost, path);
    }

    private String requestPath(HttpServletRequest request) {
        String contextPath = httpConfig.getContextPath();
        String uri = request.getRequestURI();
        return contextPath == null || contextPath.isEmpty() || !uri.startsWith(contextPath)
                ? uri
                : uri.substring(contextPath.length());
    }

    private boolean requiresCoordinator(String path) {
        if (COORDINATOR_EXACT_PATHS.contains(path)) {
            return true;
        }
        for (String prefix : COORDINATOR_PATHS) {
            if (path.equals(prefix) || path.startsWith(prefix + "/")) {
                return true;
            }
        }
        return false;
    }

    private String leaderHost() {
        return nodeContext.masterAddress() == null ? null : nodeContext.masterAddress().getHost();
    }

    private boolean isSelfLeader() {
        return nodeContext.masterAddress() != null
                && nodeContext.masterAddress().equals(nodeContext.localAddress());
    }

    /**
     * Resolves the REST port of the leader.
     *
     * <p>A controller may bind a dynamic HTTP port, and the configured port of the follower is only
     * a fallback: the leader's endpoint is discovered over the coordinator RPC surface.
     */
    private int leaderPort() {
        if (nodeContext.masterAddress() != null) {
            try {
                int port = nodeContext.nodeHttpPort(nodeContext.masterAddress());
                if (port > 0) {
                    return port;
                }
            } catch (RuntimeException e) {
                LOG.debug("Cannot resolve the REST port of the coordinator leader", e);
            }
        }
        return httpConfig.getPort();
    }

    private void forward(
            HttpServletRequest request,
            HttpServletResponse response,
            String leaderHost,
            String path)
            throws IOException {
        int port = leaderPort();
        if (port <= 0) {
            response.sendError(
                    HttpServletResponse.SC_SERVICE_UNAVAILABLE,
                    "The REST port of the quorum controllers is not fixed; set "
                            + "seatunnel.engine.http.port so followers can forward requests");
            return;
        }
        String query = request.getQueryString();
        URL url =
                new URL(
                        "http://"
                                + leaderHost
                                + ":"
                                + port
                                + httpConfig.getContextPath()
                                + path
                                + (query == null ? "" : "?" + query));
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        try {
            connection.setRequestMethod(request.getMethod());
            connection.setConnectTimeout(CONNECT_TIMEOUT_MS);
            connection.setReadTimeout(READ_TIMEOUT_MS);
            connection.setDoInput(true);
            String authorization = request.getHeader("Authorization");
            if (authorization != null) {
                connection.setRequestProperty("Authorization", authorization);
            }
            String contentType = request.getContentType();
            if (contentType != null) {
                connection.setRequestProperty("Content-Type", contentType);
            }
            byte[] body = readBody(request);
            if (body.length > 0) {
                connection.setDoOutput(true);
                connection.setFixedLengthStreamingMode(body.length);
                try (OutputStream output = connection.getOutputStream()) {
                    output.write(body);
                }
            }

            int status = connection.getResponseCode();
            response.setStatus(status);
            String responseType = connection.getContentType();
            if (responseType != null) {
                response.setContentType(responseType);
            }
            InputStream stream =
                    status >= HttpURLConnection.HTTP_BAD_REQUEST
                            ? connection.getErrorStream()
                            : connection.getInputStream();
            if (stream != null) {
                byte[] payload = readAll(stream);
                response.getOutputStream().write(payload);
            }
            response.flushBuffer();
        } catch (IOException e) {
            LOG.warn(
                    "Forwarding {} {} to coordinator {}:{} failed",
                    request.getMethod(),
                    path,
                    leaderHost,
                    port,
                    e);
            if (!response.isCommitted()) {
                response.sendError(
                        HttpServletResponse.SC_BAD_GATEWAY,
                        "The quorum coordinator could not be reached: " + e.getMessage());
            }
        } finally {
            connection.disconnect();
        }
    }

    private static byte[] readBody(HttpServletRequest request) throws IOException {
        try (InputStream input = request.getInputStream()) {
            return readAll(input);
        }
    }

    private static byte[] readAll(InputStream input) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int length;
        while ((length = input.read(buffer)) != -1) {
            output.write(buffer, 0, length);
        }
        return output.toByteArray();
    }

    /** @return the UTF-8 form of a forwarded body, used in diagnostics */
    static String bodyText(byte[] body) {
        return new String(body, StandardCharsets.UTF_8);
    }

    @Override
    public void destroy() {}
}
