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

import org.apache.seatunnel.engine.core.serializable.LegacyJobTypeIds;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

/** Compatibility type for a LogicalEdge in the SeaTunnel 3.1 job serializer factory. */
public class LogicalEdge extends JobGraphEdge<LogicalVertex> implements IdentifiedDataSerializable {
    public LogicalEdge() {}

    public LogicalEdge(Long inputVertexId, Long targetVertexId) {
        super(inputVertexId, targetVertexId);
    }

    public LogicalEdge(LogicalVertex inputVertex, LogicalVertex targetVertex) {
        super(inputVertex, targetVertex);
    }

    @Override
    public LogicalVertex getInputVertex() {
        return super.getInputVertex();
    }

    @Override
    public LogicalVertex getTargetVertex() {
        return super.getTargetVertex();
    }

    @Override
    public void setInputVertex(LogicalVertex inputVertex) {
        super.setInputVertex(inputVertex);
    }

    @Override
    public void setTargetVertex(LogicalVertex targetVertex) {
        super.setTargetVertex(targetVertex);
    }

    @Override
    public int getFactoryId() {
        return LegacyJobTypeIds.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return LegacyJobTypeIds.LOGICAL_EDGE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        // To prevent circular serialization, we only serialize the ID of vertices for edges
        out.writeLong(getInputVertexId());
        out.writeLong(getTargetVertexId());
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        setInputVertexId(in.readLong());
        setTargetVertexId(in.readLong());
    }
}
