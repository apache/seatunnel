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

package org.apache.seatunnel.engine.compat.hazelcast;

import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.core.dag.logical.JobGraphEdge;
import org.apache.seatunnel.engine.core.dag.logical.JobGraphVertex;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalEdge;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.Progress;
import org.apache.seatunnel.engine.server.task.TaskGroupDeployment;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

/** Converts engine job values to the registered representations understood by a 3.1 member. */
public final class LegacyJobPayloads {
    private LegacyJobPayloads() {}

    static Object wireValue(Object value) {
        if (value instanceof IdentifiedDataSerializable) {
            return value;
        }
        if (value instanceof Progress) {
            return WireTaskProgress.of((Progress) value);
        }
        if (value instanceof TaskLocation) {
            return WireTaskLocation.of((TaskLocation) value);
        }
        if (value instanceof TaskGroupDeployment) {
            return TaskGroupImmutableInformation.forWire((TaskGroupDeployment) value);
        }
        if (value instanceof JobDeployment) {
            return JobImmutableInformation.forWire((JobDeployment) value);
        }
        if (value instanceof JobGraph) {
            return LogicalDag.forWire((JobGraph<?, ?>) value);
        }
        if (value instanceof JobGraphVertex) {
            JobGraphVertex vertex = (JobGraphVertex) value;
            return new LogicalVertex(
                    vertex.getVertexId(), vertex.getAction(), vertex.getParallelism());
        }
        if (value instanceof JobGraphEdge) {
            JobGraphEdge<?> edge = (JobGraphEdge<?>) value;
            return new LogicalEdge(edge.getInputVertexId(), edge.getTargetVertexId());
        }
        return value;
    }

    /** Copies only the three fields persisted by the released JobConfig serializer. */
    public static JobConfig jobConfig(JobSettings settings) {
        if (settings == null || settings instanceof JobConfig) {
            return (JobConfig) settings;
        }
        JobConfig legacy = new JobConfig();
        legacy.setName(settings.getName());
        legacy.setJobContext(settings.getJobContext());
        legacy.setEnvOptions(settings.getEnvOptions());
        return legacy;
    }
}
