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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.protocol.MemberObservationProtocol.Operation;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.rest.service.JobInfoQuery;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService.JobPage;

import lombok.AllArgsConstructor;

/** Transfers the owner's rendered job views while preserving JSON number precision. */
@AllArgsConstructor
final class MemberJobQueries implements JobInfoQuery {
    private final MemberObservabilityGateway remote;

    @Override
    public ObjectNode getJobInfoJson(Long jobId) {
        return JsonUtils.parseObject(remote.coordinatorJson(Operation.JOB_DETAIL, jobId));
    }

    @Override
    public ArrayNode getRunningJobsJson() {
        return running(false);
    }

    @Override
    public ArrayNode getRunningJobsSummaryJson() {
        return running(true);
    }

    private ArrayNode running(boolean summary) {
        return JsonUtils.parseArray(remote.coordinatorJson(Operation.RUNNING_JOBS, summary));
    }

    @Override
    public ArrayNode getJobsByStateJson(String state) {
        return JsonUtils.parseArray(remote.coordinatorJson(Operation.FINISHED_JOBS, state));
    }

    @Override
    public JobPage getJobsByStateJson(String state, int start, int rows) {
        ObjectNode page =
                JsonUtils.parseObject(
                        remote.coordinatorJson(
                                Operation.FINISHED_JOB_PAGE, new PageRequest(state, start, rows)));
        return new JobPage((ArrayNode) page.required("data"), page.required("total").intValue());
    }

    static JsonNode read(EngineMember member, Operation operation, String body) {
        // Reject a request delivered to the former owner before opening its state stores.
        member.getCoordinatorService();
        JobInfoQuery jobs = member.getMemberBindings().restServices().getJobInfo();
        switch (operation) {
            case JOB_DETAIL:
                return jobs.getJobInfoJson(
                        MemberObservabilityGateway.JSON.fromJson(body, Long.class));
            case RUNNING_JOBS:
                return MemberObservabilityGateway.JSON.fromJson(body, Boolean.class)
                        ? jobs.getRunningJobsSummaryJson()
                        : jobs.getRunningJobsJson();
            case FINISHED_JOBS:
                return jobs.getJobsByStateJson(
                        MemberObservabilityGateway.JSON.fromJson(body, String.class));
            case FINISHED_JOB_PAGE:
                PageRequest request =
                        MemberObservabilityGateway.JSON.fromJson(body, PageRequest.class);
                JobPage page = jobs.getJobsByStateJson(request.state, request.start, request.rows);
                return JsonUtils.createObjectNode()
                        .put("total", page.getTotal())
                        .set("data", page.getData());
            default:
                throw new AssertionError(operation);
        }
    }

    @AllArgsConstructor
    private static final class PageRequest {
        String state;
        int start;
        int rows;
    }
}
