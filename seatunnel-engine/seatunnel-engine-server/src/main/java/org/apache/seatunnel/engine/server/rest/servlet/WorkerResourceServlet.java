/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.rest.servlet;

import org.apache.seatunnel.engine.server.rest.HazelcastRestNodeContext;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;
import org.apache.seatunnel.engine.server.rest.service.WorkerResourceService;

import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;

/** Serves the read-only worker resource snapshot. */
public class WorkerResourceServlet extends BaseServlet {

    private final WorkerResourceService workerResourceService;

    public WorkerResourceServlet(RestNodeContext nodeContext) {
        this(nodeContext, new WorkerResourceService(nodeContext));
    }

    /** Creates the servlet on a Hazelcast member. */
    public WorkerResourceServlet(NodeEngineImpl nodeEngine) {
        this(HazelcastRestNodeContext.of(nodeEngine));
    }

    WorkerResourceServlet(NodeEngineImpl nodeEngine, WorkerResourceService workerResourceService) {
        this(HazelcastRestNodeContext.of(nodeEngine), workerResourceService);
    }

    WorkerResourceServlet(
            RestNodeContext nodeContext, WorkerResourceService workerResourceService) {
        super(nodeContext);
        this.workerResourceService = workerResourceService;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp)
            throws ServletException, IOException {
        writeJson(resp, workerResourceService.getWorkerResources());
    }
}
