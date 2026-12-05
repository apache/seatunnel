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

package org.apache.seatunnel.engine.core.dag.logical;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.utils.IdGenerator;

import lombok.Getter;
import lombok.NonNull;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Logical actions, directed edges and job settings used by the engine planner. Vertices are kept in
 * insertion order so their deployment payloads can be paired with the corresponding connector jars.
 *
 * @param <V> the graph's vertex type
 * @param <E> the graph's edge type
 */
public class JobGraph<V extends JobGraphVertex, E extends JobGraphEdge<V>> implements Serializable {
    private static final long serialVersionUID = 1L;

    @Getter protected JobSettings jobConfig;
    private final Set<E> edges = new LinkedHashSet<>();
    private final LinkedHashMap<Long, V> logicalVertexMap = new LinkedHashMap<>();
    @Getter protected IdGenerator idGenerator;
    private boolean isStartWithSavePoint = false;

    public JobGraph() {}

    public JobGraph(@NonNull JobSettings jobConfig, @NonNull IdGenerator idGenerator) {
        this.jobConfig = jobConfig;
        this.idGenerator = idGenerator;
    }

    /** Captures only topology. Each action is decoded separately with its own plugin loader. */
    public JobGraph<JobGraphVertex, JobGraphEdge<JobGraphVertex>> descriptor() {
        return descriptor(jobConfig);
    }

    /** Copies the topology with the persisted settings representation selected by the caller. */
    public JobGraph<JobGraphVertex, JobGraphEdge<JobGraphVertex>> descriptor(JobSettings settings) {
        JobGraph<JobGraphVertex, JobGraphEdge<JobGraphVertex>> result = new JobGraph<>();
        result.jobConfig = settings;
        result.idGenerator = idGenerator;
        result.setStartWithSavePoint(isStartWithSavePoint);
        for (JobGraphEdge<?> edge : edges) {
            result.addEdge(new JobGraphEdge<>(edge.getInputVertexId(), edge.getTargetVertexId()));
        }
        return result;
    }

    public void addLogicalVertex(V logicalVertex) {
        logicalVertexMap.put(logicalVertex.getVertexId(), logicalVertex);
    }

    public void addEdge(E logicalEdge) {
        edges.add(logicalEdge);
    }

    public Set<E> getEdges() {
        return this.edges;
    }

    public LinkedHashMap<Long, V> getLogicalVertexMap() {
        return logicalVertexMap;
    }

    public boolean isStartWithSavePoint() {
        return isStartWithSavePoint;
    }

    public void setStartWithSavePoint(boolean startWithSavePoint) {
        isStartWithSavePoint = startWithSavePoint;
    }

    @NonNull public ObjectNode getLogicalDagAsJson() {
        ObjectNode logicalDag = JsonUtils.createObjectNode();
        ArrayNode vertices = JsonUtils.createArrayNode();

        logicalVertexMap.values().stream()
                .forEach(
                        v -> {
                            ObjectNode vertex = JsonUtils.createObjectNode();
                            vertex.put("id", v.getVertexId());
                            vertex.put(
                                    "name",
                                    v.getAction().getName() + "(id=" + v.getVertexId() + ")");
                            vertex.put("parallelism", v.getParallelism());
                            vertices.add(vertex);
                        });
        logicalDag.set("vertices", vertices);

        ArrayNode edges = JsonUtils.createArrayNode();
        this.edges.stream()
                .forEach(
                        e -> {
                            ObjectNode edge = JsonUtils.createObjectNode();
                            edge.put(
                                    "inputVertex",
                                    logicalVertexMap
                                            .get(e.getInputVertexId())
                                            .getAction()
                                            .getName());
                            edge.put(
                                    "targetVertex",
                                    logicalVertexMap
                                            .get(e.getTargetVertexId())
                                            .getAction()
                                            .getName());
                            edges.add(edge);
                        });

        logicalDag.set("edges", edges);
        return logicalDag;
    }

    @Override
    public String toString() {
        return getLogicalDagAsJson().toString();
    }
}
