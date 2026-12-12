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

import org.apache.seatunnel.engine.server.operation.TraceCaptureOperation;
import org.apache.seatunnel.engine.server.operation.TraceCaptureOperation.Command;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Member;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/** Authenticated Jetty API. Limits are job policy, never overridable in the request. */
public class TraceCaptureServlet extends BaseServlet {
    public TraceCaptureServlet(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    @Override
    protected void doGet(HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        execute(request, response, Command.READ);
    }

    @Override
    protected void doPost(HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        String action = request.getParameter("action");
        if (!"start".equals(action) && !"stop".equals(action)) {
            response.sendError(
                    HttpServletResponse.SC_BAD_REQUEST, "Expected action=start or action=stop");
            return;
        }
        execute(request, response, "start".equals(action) ? Command.START : Command.STOP);
    }

    private void execute(HttpServletRequest request, HttpServletResponse response, Command command)
            throws IOException {
        response.setHeader("Cache-Control", "no-store");
        String path = request.getPathInfo();
        long jobId;
        try {
            if (path == null || !path.matches("/[0-9]+")) {
                throw new NumberFormatException();
            }
            jobId = Long.parseLong(path.substring(1));
        } catch (NumberFormatException invalid) {
            response.sendError(HttpServletResponse.SC_BAD_REQUEST, "Expected a numeric job id");
            return;
        }

        JsonArray workers = new JsonArray();
        long start = System.currentTimeMillis();
        int remaining = 8 * 1024 * 1024;
        boolean partial = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (Member member : nodeEngine.getClusterService().getMembers()) {
            JsonObject worker = new JsonObject().add("member", member.getAddress().toString());
            long budget = deadline - System.nanoTime();
            if (budget <= 0) {
                partial = true;
                break;
            }
            try {
                String result =
                        NodeEngineUtil.<String>sendOperationToMemberNode(
                                        nodeEngine,
                                        new TraceCaptureOperation(jobId, command, start),
                                        member.getAddress())
                                .get(budget, TimeUnit.NANOSECONDS);
                if (result == null) {
                    continue;
                }
                remaining -= result.getBytes(StandardCharsets.UTF_8).length;
                if (remaining < 0) {
                    partial = true;
                    workers.add(worker.add("error", "Response limit exceeded"));
                    break;
                }
                workers.add(worker.add("capture", Json.parse(result)));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                partial = true;
                break;
            } catch (Exception unavailable) {
                partial = true;
                workers.add(worker.add("error", "Worker unavailable"));
            }
        }
        writeJson(
                response,
                new JsonObject()
                        .add("jobId", Long.toString(jobId))
                        .add("partial", partial)
                        .add("workers", workers),
                workers.size() == 0 && !partial
                        ? HttpServletResponse.SC_NOT_FOUND
                        : HttpServletResponse.SC_OK);
    }
}
