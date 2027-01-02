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
import org.apache.seatunnel.engine.server.rest.service.WorkerGroupService;

import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Map;

/**
 * Serves one of the two requests that bring the worker groups back into use after their stored
 * definition could not be read: {@code POST /recover-worker-groups} and {@code POST
 * /resume-worker-groups}. An instance serves the request it was created for.
 *
 * <p>They are not served below {@code /worker-groups}, because the path behind it is the name of a
 * group, and a group may be called {@code recover} or {@code resume}.
 */
public class WorkerGroupsRecoveryServlet extends BaseServlet {

    /** One of the two requests, as the service carries it out. */
    @FunctionalInterface
    public interface Request {

        /**
         * @param service the service that applies the request on the active master
         * @param path the request path after the URL of the request
         * @param queryParameters query parameters of the request
         * @return the worker groups after the request
         */
        WorkerGroupSnapshot apply(
                WorkerGroupService service, String path, Map<String, String> queryParameters);
    }

    private final WorkerGroupService workerGroupService;

    private final Request request;

    public WorkerGroupsRecoveryServlet(NodeEngineImpl nodeEngine, Request request) {
        super(nodeEngine);
        this.workerGroupService = new WorkerGroupService(nodeEngine);
        this.request = request;
    }

    @Override
    public void doPost(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo();
        Map<String, String> queryParameters = getQueryParameterMap(req);
        WorkerGroupsServlet.respond(
                this, resp, () -> request.apply(workerGroupService, path, queryParameters));
    }
}
