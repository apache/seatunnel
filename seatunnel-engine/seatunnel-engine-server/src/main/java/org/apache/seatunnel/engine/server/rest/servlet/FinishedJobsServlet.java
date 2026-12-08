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

import org.apache.seatunnel.engine.server.rest.HazelcastRestNodeContext;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;

import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;

public class FinishedJobsServlet extends PageBaseServlet {

    private static final long serialVersionUID = 1L;

    private final JobInfoService jobInfoService;

    public FinishedJobsServlet(RestNodeContext nodeContext) {
        this(nodeContext, new JobInfoService(nodeContext));
    }

    /** Creates the servlet on a Hazelcast member. */
    public FinishedJobsServlet(NodeEngineImpl nodeEngine) {
        this(HazelcastRestNodeContext.of(nodeEngine));
    }

    /** Visible for testing, so the service can be substituted without a running node engine. */
    FinishedJobsServlet(NodeEngineImpl nodeEngine, JobInfoService jobInfoService) {
        this(HazelcastRestNodeContext.of(nodeEngine), jobInfoService);
    }

    FinishedJobsServlet(RestNodeContext nodeContext, JobInfoService jobInfoService) {
        super(nodeContext);
        this.jobInfoService = jobInfoService;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp)
            throws ServletException, IOException {

        String state = req.getPathInfo();

        if (state != null && state.length() > 1) {
            state = state.substring(1);
        } else {
            state = "";
        }

        PageParams pageParams = pageParams(req);
        if (pageParams == null) {
            writeJson(resp, jobInfoService.getJobsByStateJson(state));
            return;
        }

        // slice at the source: building the whole listing and paginating afterwards would do the
        // per-job metrics and DAG lookups for every retained job just to discard all but one page
        JobInfoService.JobPage jobPage =
                jobInfoService.getJobsByStateJson(
                        state, pageParams.getStart(), pageParams.getRows());
        checkPageInRange(pageParams, jobPage.getTotal());
        writeJsonPage(resp, jobPage.getData(), jobPage.getTotal());
    }
}
