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
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * A LogicalDag describe the logical plan run by SeaTunnel Engine {@link LogicalVertex} defines an
 * operator, and {@link LogicalEdge} defines the relationship between the two operators.
 *
 * <p>{@link LogicalVertex} not a final executable object. It will be optimized when generate
 * PhysicalDag in JobMaster.
 *
 * <p>There are three basic kinds of vertices:
 *
 * <ol>
 *   <li><em>SeaTunnelSource</em> with just outbound edges;
 *   <li><em>SeaTunnelTransform</em> with both inbound and outbound edges;
 *   <li><em>SeaTunnelSink</em> with just inbound edges.
 * </ol>
 *
 * Data travels from sources to sinks and is transformed and reshaped as it passes through the
 * processors.
 */
@Slf4j
public class LogicalDag implements IdentifiedDataSerializable {

    @Getter private JobConfig jobConfig;
    private final Set<LogicalEdge> edges = new LinkedHashSet<>();
    private final LinkedHashMap<Long, LogicalVertex> logicalVertexMap = new LinkedHashMap<>();
    private IdGenerator idGenerator;
    private boolean isStartWithSavePoint = false;

    public LogicalDag() {}

    public LogicalDag(@NonNull JobConfig jobConfig, @NonNull IdGenerator idGenerator) {
        this.jobConfig = jobConfig;
        this.idGenerator = idGenerator;
    }

    public void addLogicalVertex(LogicalVertex logicalVertex) {
        logicalVertexMap.put(logicalVertex.getVertexId(), logicalVertex);
    }

    public void addEdge(LogicalEdge logicalEdge) {
        edges.add(logicalEdge);
    }

    public Set<LogicalEdge> getEdges() {
        return this.edges;
    }

    public LinkedHashMap<Long, LogicalVertex> getLogicalVertexMap() {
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
    public int getFactoryId() {
        return JobDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return JobDataSerializerHook.LOGICAL_DAG;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(edges.size());

        for (LogicalEdge edge : edges) {
            out.writeObject(edge);
        }

        out.writeObject(jobConfig);
        out.writeObject(idGenerator);

        out.writeBoolean(isStartWithSavePoint);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {

        int edgeCount = in.readInt();

        for (int i = 0; i < edgeCount; i++) {
            LogicalEdge edge = in.readObject();
            edges.add(edge);
        }

        jobConfig = in.readObject();
        idGenerator = in.readObject();

        isStartWithSavePoint = in.readBoolean();
    }

    @Override
    public String toString() {
        return getLogicalDagAsJson().toString();
    }
}
