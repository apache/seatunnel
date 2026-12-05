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

import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.actions.Action;

import lombok.NonNull;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Builds a graph from a list of actions and their upstream actions. Edges retain insertion order.
 * Concrete graph factories select the vertex and edge representation for a deployment.
 */
public abstract class JobGraphGenerator<V extends JobGraphVertex, E extends JobGraphEdge<V>> {
    private final List<Action> actions;
    protected final JobSettings jobConfig;
    protected final IdGenerator idGenerator;
    private final boolean isStartWithSavePoint;

    private final Map<Long, V> logicalVertexMap = new LinkedHashMap<>();

    /**
     * key: input vertex id; <br>
     * value: target vertices id;
     */
    private final Map<Long, LinkedHashSet<Long>> inputVerticesMap = new LinkedHashMap<>();

    protected JobGraphGenerator(
            @NonNull List<Action> actions,
            @NonNull JobSettings jobConfig,
            @NonNull IdGenerator idGenerator) {
        this(actions, jobConfig, idGenerator, false);
    }

    protected JobGraphGenerator(
            @NonNull List<Action> actions,
            @NonNull JobSettings jobConfig,
            @NonNull IdGenerator idGenerator,
            boolean isStartWithSavePoint) {
        this.actions = actions;
        this.jobConfig = jobConfig;
        this.idGenerator = idGenerator;
        this.isStartWithSavePoint = isStartWithSavePoint;
        if (actions.isEmpty()) {
            throw new IllegalStateException("No actions define in the job. Cannot execute.");
        }
    }

    /** Generates planner vertices and edges in upstream-first order. */
    public static JobGraph<JobGraphVertex, JobGraphEdge<JobGraphVertex>> generate(
            List<Action> actions,
            JobSettings jobConfig,
            IdGenerator idGenerator,
            boolean isStartWithSavePoint) {
        JobGraphGenerator<JobGraphVertex, JobGraphEdge<JobGraphVertex>> generator =
                new JobGraphGenerator<>(actions, jobConfig, idGenerator, isStartWithSavePoint) {
                    @Override
                    protected JobGraphVertex vertex(long id, Action action) {
                        return new JobGraphVertex(id, action, action.getParallelism());
                    }

                    @Override
                    protected JobGraphEdge<JobGraphVertex> edge(long inputId, long targetId) {
                        return new JobGraphEdge<>(inputId, targetId);
                    }
                };
        return generator.populate(new JobGraph<>(jobConfig, idGenerator));
    }

    protected <G extends JobGraph<V, E>> G populate(G graph) {
        actions.forEach(this::createLogicalVertex);
        Set<E> logicalEdges = createLogicalEdges();
        graph.getEdges().addAll(logicalEdges);
        graph.getLogicalVertexMap().putAll(logicalVertexMap);
        graph.setStartWithSavePoint(isStartWithSavePoint);
        return graph;
    }

    private void createLogicalVertex(Action action) {
        final Long logicalVertexId = action.getId();
        if (logicalVertexMap.containsKey(logicalVertexId)) {
            return;
        }
        // connection vertices info
        action.getUpstream()
                .forEach(
                        inputAction -> {
                            createLogicalVertex(inputAction);
                            inputVerticesMap
                                    .computeIfAbsent(
                                            inputAction.getId(), id -> new LinkedHashSet<>())
                                    .add(logicalVertexId);
                        });

        final V logicalVertex = vertex(logicalVertexId, action);
        logicalVertexMap.put(logicalVertexId, logicalVertex);
    }

    private Set<E> createLogicalEdges() {
        return inputVerticesMap.entrySet().stream()
                .map(
                        entry ->
                                entry.getValue().stream()
                                        .map(targetId -> edge(entry.getKey(), targetId))
                                        .collect(Collectors.toList()))
                .flatMap(Collection::stream)
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    protected abstract V vertex(long id, Action action);

    protected abstract E edge(long inputId, long targetId);
}
