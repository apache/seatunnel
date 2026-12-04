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
import org.apache.seatunnel.engine.compat.hazelcast.LegacyJobPayloads;
import org.apache.seatunnel.engine.common.utils.IdGenerator;

import org.apache.seatunnel.engine.core.serializable.LegacyJobTypeIds;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

/** Compatibility type for a LogicalDag in the SeaTunnel 3.1 job serializer factory. */
public class LogicalDag extends JobGraph<LogicalVertex, LogicalEdge>
        implements IdentifiedDataSerializable {
    public LogicalDag() {}

    public LogicalDag(JobConfig jobConfig, IdGenerator idGenerator) {
        super(jobConfig, idGenerator);
    }

    /**
     * Builds the 3.1 graph descriptor. The submitter encodes vertices separately with their jar
     * metadata, so the descriptor carries only edges, job settings, the ID generator and savepoint
     * flag.
     */
    public static LogicalDag forWire(JobGraph<?, ?> graph) {
        LogicalDag legacy = new LogicalDag();
        legacy.jobConfig = LegacyJobPayloads.jobConfig(graph.getJobConfig());
        legacy.idGenerator = graph.getIdGenerator();
        legacy.setStartWithSavePoint(graph.isStartWithSavePoint());
        for (JobGraphEdge<?> edge : graph.getEdges()) {
            legacy.addEdge(new LogicalEdge(edge.getInputVertexId(), edge.getTargetVertexId()));
        }
        return legacy;
    }

    @Override
    public void addLogicalVertex(LogicalVertex vertex) {
        super.addLogicalVertex(vertex);
    }

    @Override
    public void addEdge(LogicalEdge edge) {
        super.addEdge(edge);
    }

    @Override
    public JobConfig getJobConfig() {
        return (JobConfig) super.getJobConfig();
    }

    @Override
    public int getFactoryId() {
        return LegacyJobTypeIds.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return LegacyJobTypeIds.LOGICAL_DAG;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(getEdges().size());

        for (LogicalEdge edge : getEdges()) {
            out.writeObject(edge);
        }

        out.writeObject(jobConfig);
        out.writeObject(idGenerator);

        out.writeBoolean(isStartWithSavePoint());
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {

        int edgeCount = in.readInt();

        for (int i = 0; i < edgeCount; i++) {
            LogicalEdge edge = in.readObject();
            addEdge(edge);
        }

        jobConfig = in.readObject();
        idGenerator = in.readObject();

        setStartWithSavePoint(in.readBoolean());
    }
}
