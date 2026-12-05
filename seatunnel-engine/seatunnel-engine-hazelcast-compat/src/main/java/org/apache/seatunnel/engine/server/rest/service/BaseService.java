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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.rest.service.hazelcast.HazelcastRestServices;
import org.apache.seatunnel.engine.server.utils.RestUtil;

import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Map;
import java.util.function.Supplier;

/** Exposes the REST job operations and JSON representation published with the 3.1 server. */
public abstract class BaseService {
    protected final NodeEngineImpl nodeEngine;
    private final Supplier<RestServices> memberServices;

    public BaseService(NodeEngineImpl nodeEngine) {
        this.nodeEngine = nodeEngine;
        this.memberServices = HazelcastRestServices.memberServices(nodeEngine);
    }

    final RestServices services() {
        return memberServices.get();
    }

    public static void retainRunningJobDagJsonCache() {
        JobRestService.retainRunningJobDagJsonCache();
    }

    public static void releaseRunningJobDagJsonCache() {
        JobRestService.releaseRunningJobDagJsonCache();
    }

    protected SeaTunnelServer getSeaTunnelServer(boolean shouldBeMaster) {
        return HazelcastRestServices.findServer(nodeEngine, shouldBeMaster);
    }

    protected JsonObject convertToJson(JobInfo info, long jobId) {
        return convertToJson(info, jobId, true);
    }

    protected JsonObject convertToJson(JobInfo info, long jobId, boolean withDiagnostics) {
        return object(services().getJobInfo().convertToJson(info, jobId, withDiagnostics));
    }

    protected JsonObject getJobInfoJson(
            JobHistoryService.JobState state, String metrics, JobDAGInfo dag) {
        return object(JobRestService.getJobInfoJson(state, metrics, dag));
    }

    public JsonObject metricsToJsonObject(Map<String, Object> metrics) {
        return object(JobRestService.metricsToJsonObject(metrics));
    }

    protected JsonNode requestHandle(byte[] body) {
        return RestUtil.parseRequestBody(body);
    }

    protected void handleStopJob(Map<String, Object> options, SeaTunnelServer server, Node node) {
        services().getJobInfo().handleStopJob(options, server);
    }

    protected String mapToUrlParams(Map<String, String> params) {
        return JobRestService.mapToUrlParams(params);
    }

    protected JsonObject submitJobInternal(
            Config config, Map<String, String> params, SeaTunnelServer server, Node node) {
        return object(services().getJobInfo().submitJobInternal(config, params, server));
    }

    protected JsonArray getSystemMonitoringInformationJsonValues() {
        return Json.parse(
                        services()
                                .getSystemMonitoring()
                                .getSystemMonitoringInformationJsonValues()
                                .toString())
                .asArray();
    }

    private static JsonObject object(JsonNode value) {
        return Json.parse(value.toString()).asObject();
    }
}
