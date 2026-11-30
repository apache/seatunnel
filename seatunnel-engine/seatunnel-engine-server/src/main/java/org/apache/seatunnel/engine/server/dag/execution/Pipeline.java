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

package org.apache.seatunnel.engine.server.dag.execution;

import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Pipeline {

    /** The ID of the pipeline. */
    private final Integer id;

    private final List<ExecutionEdge> edges;

    private final Map<Long, ExecutionVertex> vertexes;

    Pipeline(Integer id, List<ExecutionEdge> edges, Map<Long, ExecutionVertex> vertexes) {
        this.id = id;
        this.edges = edges;
        this.vertexes = vertexes;
    }

    public Integer getId() {
        return id;
    }

    public List<ExecutionEdge> getEdges() {
        return edges;
    }

    public Map<Long, ExecutionVertex> getVertexes() {
        return vertexes;
    }

    /**
     * Returns every checkpoint state key of this pipeline with the parallelism of its action. A
     * sink with a restorable committer has a second key for its commit information, see {@link
     * ActionStateKey#ofCommitInfo(Action)}.
     */
    public Map<ActionStateKey, Integer> getActions() {
        Map<ActionStateKey, Integer> actions = new HashMap<>();
        for (ExecutionVertex vertex : vertexes.values()) {
            Action action = vertex.getAction();
            putUnique(actions, ActionStateKey.of(action), action.getParallelism());
            if (action instanceof SinkAction
                    && ((SinkAction<?, ?, ?, ?>) action).hasRestorableCommitter()) {
                putUnique(actions, ActionStateKey.ofCommitInfo(action), action.getParallelism());
            }
        }
        return actions;
    }

    /** Keeps the duplicate-key failure of the former {@code Collectors.toMap} collection. */
    private static void putUnique(
            Map<ActionStateKey, Integer> actions, ActionStateKey key, Integer parallelism) {
        Integer previous = actions.putIfAbsent(key, parallelism);
        if (previous != null) {
            throw new IllegalStateException(
                    String.format(
                            "Duplicate key %s (attempted merging values %s and %s)",
                            key, previous, parallelism));
        }
    }
}
