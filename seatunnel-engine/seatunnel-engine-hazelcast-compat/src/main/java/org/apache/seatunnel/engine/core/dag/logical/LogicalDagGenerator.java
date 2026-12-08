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

import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.actions.Action;

import java.util.List;

/** Constructs the graph value types understood by the deployed 3.1 Hazelcast serializer. */
public class LogicalDagGenerator extends JobGraphGenerator<LogicalVertex, LogicalEdge> {

    public LogicalDagGenerator(List<Action> actions, JobConfig jobConfig, IdGenerator idGenerator) {
        super(actions, jobConfig, idGenerator);
    }

    public LogicalDagGenerator(
            List<Action> actions,
            JobConfig jobConfig,
            IdGenerator idGenerator,
            boolean isStartWithSavePoint) {
        super(actions, jobConfig, idGenerator, isStartWithSavePoint);
    }

    public LogicalDag generate() {
        return populate(new LogicalDag((JobConfig) jobConfig, idGenerator));
    }

    @Override
    protected LogicalVertex vertex(long id, Action action) {
        return new LogicalVertex(id, action, action.getParallelism());
    }

    @Override
    protected LogicalEdge edge(long inputId, long targetId) {
        return new LogicalEdge(inputId, targetId);
    }
}
