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

import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonObject;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The SeaTunnel 3.1 SDK and serialized history record for an execution topology. */
@AllArgsConstructor
@NoArgsConstructor
@Data
public class JobDAGInfo implements JobGraphInfo, Serializable {
    private static final long serialVersionUID = 1L;

    Long jobId;
    Map<String, Object> envOptions;
    Map<Integer, List<Edge>> pipelineEdges;
    Map<Long, VertexInfo> vertexInfoMap;
    ExecutionAddress master;
    Set<ExecutionAddress> historyExecutionPlan;

    /** Adapts an engine snapshot while preserving the six fields declared in the 3.1 stream. */
    public static JobDAGInfo from(JobGraphInfo info) {
        if (info == null || info instanceof JobDAGInfo) {
            return (JobDAGInfo) info;
        }
        return new JobDAGInfo(
                info.getJobId(),
                info.getEnvOptions(),
                info.getPipelineEdges(),
                info.getVertexInfoMap(),
                info.getMaster(),
                info.getHistoryExecutionPlan());
    }

    /** Returns the JSON value type used in the 3.1 SDK method descriptor. */
    public JsonObject toJsonObject() {
        return Json.parse(toJsonNode().toString()).asObject();
    }
}
