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

package org.apache.seatunnel.engine.core.job;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.common.utils.JsonUtils;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** Read-only execution topology reported for a running or retained job. */
public interface JobGraphInfo {
    /** Returns the job identifier assigned by the submitting client or coordinator. */
    Long getJobId();

    /** Returns the submitted job's environment options, including their original value types. */
    Map<String, Object> getEnvOptions();

    /** Returns the directed edges grouped by pipeline ID. */
    Map<Integer, List<Edge>> getPipelineEdges();

    /** Returns vertex metadata indexed by vertex ID. */
    Map<Long, VertexInfo> getVertexInfoMap();

    /** Returns the coordinator recorded for this execution. */
    ExecutionAddress getMaster();

    /** Returns workers retained for historical execution and log lookup. */
    Set<ExecutionAddress> getHistoryExecutionPlan();

    /** Returns the topology in the JSON shape used by the job detail endpoints. */
    default ObjectNode toJsonNode() {
        ObjectNode pipelineEdgesJsonObject = JsonUtils.createObjectNode();

        for (Map.Entry<Integer, List<Edge>> entry : getPipelineEdges().entrySet()) {
            ArrayNode jsonArray = JsonUtils.createArrayNode();
            for (Edge edge : entry.getValue()) {
                ObjectNode edgeJsonObject = JsonUtils.createObjectNode();
                edgeJsonObject.put("inputVertexId", edge.getInputVertexId().toString());
                edgeJsonObject.put("targetVertexId", edge.getTargetVertexId().toString());
                jsonArray.add(edgeJsonObject);
            }
            pipelineEdgesJsonObject.set(entry.getKey().toString(), jsonArray);
        }

        ObjectNode jsonObject = JsonUtils.createObjectNode();
        jsonObject.put("jobId", getJobId().toString());
        jsonObject.set("pipelineEdges", pipelineEdgesJsonObject);
        // The released DAG response represents each environment value as a string, so the
        // shape of this payload is unchanged.
        ObjectNode envOptionsJsonObject = JsonUtils.createObjectNode();
        getEnvOptions().forEach((key, value) -> envOptionsJsonObject.put(key, value.toString()));
        jsonObject.set("envOptions", envOptionsJsonObject);

        ArrayNode vertexInfoMapString = JsonUtils.createArrayNode();
        for (Map.Entry<Long, VertexInfo> entry : getVertexInfoMap().entrySet()) {
            ObjectNode vertexInfoJsonObj = JsonUtils.createObjectNode();
            VertexInfo vertexInfo = entry.getValue();
            vertexInfoJsonObj.put("vertexId", vertexInfo.getVertexId());
            vertexInfoJsonObj.put("type", vertexInfo.getType().getType());
            vertexInfoJsonObj.put("vertexName", vertexInfo.getConnectorType());
            ArrayNode tablePaths = JsonUtils.createArrayNode();
            for (TablePath tablePath : vertexInfo.getTablePaths()) {
                tablePaths.add(tablePath.toString());
            }
            vertexInfoJsonObj.set("tablePaths", tablePaths);
            vertexInfoMapString.add(vertexInfoJsonObj);
        }
        jsonObject.set("vertexInfoMap", vertexInfoMapString);
        return jsonObject;
    }
}
