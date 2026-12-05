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

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Engine-owned snapshot exchanged by member gateways and independent state stores. */
@AllArgsConstructor
@NoArgsConstructor
@Data
public final class JobGraphSnapshot implements JobGraphInfo, Serializable {
    private static final long serialVersionUID = 1L;

    private Long jobId;
    private Map<String, Object> envOptions;
    private Map<Integer, List<Edge>> pipelineEdges;
    private Map<Long, VertexInfo> vertexInfoMap;
    private ExecutionAddress master;
    private Set<ExecutionAddress> historyExecutionPlan;
}
