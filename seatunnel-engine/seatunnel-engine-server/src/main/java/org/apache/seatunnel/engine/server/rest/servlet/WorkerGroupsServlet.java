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

import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupSnapshot;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupConflictException;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupNotFoundException;
import org.apache.seatunnel.engine.server.rest.ErrResponse;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.rest.service.WorkerGroupService;

import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Serves the worker groups.
 *
 * <p>{@code GET /worker-groups} reads all groups. A group or one of its workers is changed with a
 * request on its own path: {@code POST /worker-groups/{group}} creates the group or replaces its
 * members, {@code DELETE /worker-groups/{group}} deletes it, and {@code POST} or {@code DELETE
 * /worker-groups/{group}/workers/{worker}} adds one worker to the group or removes it.
 *
 * <p>The two requests that bring the groups back into use after their stored definition could not
 * be read are served by {@link WorkerGroupsRecoveryServlet}.
 */
public class WorkerGroupsServlet extends BaseServlet {

    private final WorkerGroupService workerGroupService;

    public WorkerGroupsServlet(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
        this.workerGroupService = new WorkerGroupService(nodeEngine);
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp)
            throws ServletException, IOException {
        String path = req.getPathInfo();
        if (path != null && !path.isEmpty() && !"/".equals(path)) {
            // Answering with all groups would look like the answer for the named group.
            throw new IllegalArgumentException(
                    String.format(
                            "GET reads all worker groups at once: use GET %s.",
                            RestConstant.REST_URL_WORKER_GROUPS));
        }
        writeJson(resp, workerGroupService.getWorkerGroups());
    }

    @Override
    public void doPost(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo();
        Map<String, String> queryParameters = getQueryParameterMap(req);
        byte[] requestBody = requestBody(req);
        respond(resp, () -> workerGroupService.addOrReplace(path, queryParameters, requestBody));
    }

    @Override
    protected void doDelete(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo();
        Map<String, String> queryParameters = getQueryParameterMap(req);
        respond(resp, () -> workerGroupService.remove(path, queryParameters));
    }

    private void respond(HttpServletResponse resp, Supplier<WorkerGroupSnapshot> change)
            throws IOException {
        respond(this, resp, change);
    }

    /**
     * Writes the worker groups after a change, or why the change was rejected.
     *
     * <p>404 says that the group or the member does not exist, and 409 that the change does not fit
     * the current state and can be repeated after reading it again. A malformed request is left to
     * the exception filter, which answers 400.
     *
     * @param servlet the servlet that answers the request
     * @param resp the response to write
     * @param change applies the change and returns the worker groups after it
     */
    static void respond(
            BaseServlet servlet, HttpServletResponse resp, Supplier<WorkerGroupSnapshot> change)
            throws IOException {
        try {
            servlet.writeJson(resp, change.get());
        } catch (WorkerGroupNotFoundException e) {
            writeRejection(servlet, resp, HttpServletResponse.SC_NOT_FOUND, e);
        } catch (WorkerGroupConflictException e) {
            writeRejection(servlet, resp, HttpServletResponse.SC_CONFLICT, e);
        }
    }

    private static void writeRejection(
            BaseServlet servlet, HttpServletResponse resp, int status, RuntimeException rejection)
            throws IOException {
        ErrResponse errResponse = new ErrResponse();
        errResponse.setStatus("fail");
        errResponse.setMessage(rejection.getMessage());
        servlet.writeJson(resp, errResponse, status);
    }
}
