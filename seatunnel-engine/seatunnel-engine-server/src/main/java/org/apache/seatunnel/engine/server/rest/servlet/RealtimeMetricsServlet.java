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

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.observability.GetRealtimeMetricsOperation;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.MemberLeftException;
import com.hazelcast.spi.exception.TargetDisconnectedException;
import com.hazelcast.spi.exception.TargetNotMemberException;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * REST entry point for active-master realtime observability snapshots.
 *
 * <p>Validates the realtime metrics path, serves requests locally on the current master, and
 * forwards requests landing on a worker or standby node to the active master via {@link
 * GetRealtimeMetricsOperation}.
 */
public class RealtimeMetricsServlet extends BaseServlet {

    private static final long DEFAULT_WINDOW_MS = TimeUnit.MINUTES.toMillis(3);
    private static final long MAX_WINDOW_MS = TimeUnit.MINUTES.toMillis(10);
    static final long DEFAULT_FORWARD_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(5);

    private final long forwardTimeoutMs;

    public RealtimeMetricsServlet(NodeEngineImpl nodeEngine) {
        this(nodeEngine, DEFAULT_FORWARD_TIMEOUT_MS);
    }

    RealtimeMetricsServlet(NodeEngineImpl nodeEngine, long forwardTimeoutMs) {
        super(nodeEngine);
        if (forwardTimeoutMs <= 0L) {
            throw new IllegalArgumentException("forwardTimeoutMs must be positive");
        }
        this.forwardTimeoutMs = forwardTimeoutMs;
    }

    /**
     * Handles realtime metrics read endpoints under {@code /metrics/realtime}.
     *
     * <p>Serves locally on the current master; on any other node the read is forwarded to the
     * master via {@link GetRealtimeMetricsOperation} with a bounded wait, since realtime windows
     * only exist in the master's memory.
     */
    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp)
            throws ServletException, IOException {
        GetRealtimeMetricsOperation forwardOperation = resolveForwardOperation(req, resp);
        if (forwardOperation == null) {
            return;
        }

        Object response;
        SeaTunnelServer server = getSeaTunnelServer(true);
        if (server == null) {
            Address masterAddress = nodeEngine.getMasterAddress();
            if (masterAddress == null) {
                resp.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "No master node");
                return;
            }
            InvocationFuture<Object> future = null;
            try {
                future =
                        NodeEngineUtil.sendOperationToMemberNode(
                                nodeEngine, forwardOperation, masterAddress);
                response = future.get(forwardTimeoutMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                // cancel() releases the local future; the remote read is side-effect free.
                future.cancel(false);
                resp.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Master node timed out");
                return;
            } catch (InterruptedException e) {
                future.cancel(false);
                Thread.currentThread().interrupt();
                resp.sendError(
                        HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Master request interrupted");
                return;
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                if (isTransientMasterFailure(cause)) {
                    resp.sendError(
                            HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Master node unavailable");
                    return;
                }
                if (cause instanceof RuntimeException) {
                    throw (RuntimeException) cause;
                }
                if (cause instanceof Error) {
                    throw (Error) cause;
                }
                throw new ServletException("Failed to forward realtime metrics request", cause);
            } catch (RuntimeException e) {
                if (isTransientMasterFailure(e)) {
                    resp.sendError(
                            HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Master node unavailable");
                    return;
                }
                throw e;
            }
        } else {
            response =
                    GetRealtimeMetricsOperation.executeOnMaster(
                            server,
                            forwardOperation.getEndpoint(),
                            forwardOperation.getJobId(),
                            forwardOperation.getWindowMs());
        }

        if (response == null) {
            resp.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Realtime metrics disabled");
            return;
        }
        writeJson(resp, response);
    }

    /**
     * Parses the request into a master-read operation; writes an error response and returns null
     * when the path is invalid or unsupported.
     */
    private GetRealtimeMetricsOperation resolveForwardOperation(
            HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo();
        if (path == null || path.isEmpty() || "/".equals(path) || "/jobs".equals(path)) {
            return new GetRealtimeMetricsOperation(
                    RealtimeMetricsService.ENDPOINT_JOBS,
                    GetRealtimeMetricsOperation.UNUSED_PARAM,
                    GetRealtimeMetricsOperation.UNUSED_PARAM);
        }

        String[] parts = path.split("/");
        // pathInfo starts with '/', e.g. /jobs/{jobId}/edges
        if (parts.length >= 3 && "jobs".equals(parts[1])) {
            long jobId;
            try {
                jobId = Long.parseLong(parts[2]);
            } catch (Exception e) {
                resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid jobId");
                return null;
            }

            if (parts.length == 4 && RealtimeMetricsService.ENDPOINT_EDGES.equals(parts[3])) {
                return new GetRealtimeMetricsOperation(
                        RealtimeMetricsService.ENDPOINT_EDGES,
                        jobId,
                        clampWindowMs(parseLong(req.getParameter("windowMs"), DEFAULT_WINDOW_MS)));
            }
            if (parts.length == 4 && RealtimeMetricsService.ENDPOINT_VERTICES.equals(parts[3])) {
                return new GetRealtimeMetricsOperation(
                        RealtimeMetricsService.ENDPOINT_VERTICES,
                        jobId,
                        clampWindowMs(parseLong(req.getParameter("windowMs"), DEFAULT_WINDOW_MS)));
            }
        }

        resp.sendError(HttpServletResponse.SC_NOT_FOUND, "Unsupported endpoint");
        return null;
    }

    private static long parseLong(String value, long defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value);
        } catch (Exception ignored) {
            return defaultValue;
        }
    }

    private static long clampWindowMs(long windowMs) {
        long w = Math.max(0L, windowMs);
        return Math.min(MAX_WINDOW_MS, w);
    }

    private static boolean isTransientMasterFailure(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof TargetNotMemberException
                    || current instanceof TargetDisconnectedException
                    || current instanceof MemberLeftException
                    || current instanceof HazelcastInstanceNotActiveException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
