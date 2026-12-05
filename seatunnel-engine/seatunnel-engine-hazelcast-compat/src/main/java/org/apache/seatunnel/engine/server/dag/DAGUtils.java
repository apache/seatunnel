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

package org.apache.seatunnel.engine.server.dag;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;

import com.hazelcast.internal.serialization.SerializationService;

import java.util.List;
import java.util.Set;

/** Compatibility entry points for clients compiled against the 3.1 DAG utilities. */
public class DAGUtils {
    public static LogicalDag restoreLogicalDag(
            JobImmutableInformation job, SerializationService service, List<ClassLoader> loaders) {
        return asLegacyGraph(
                JobGraphs.restoreLogicalDag(
                        job, loaders, new HazelcastDeploymentPayloadCodec(service)));
    }

    public static LogicalDag restoreLogicalDag(
            JobImmutableInformation job, SerializationService service, ClassLoaderService loaders) {
        return asLegacyGraph(
                JobGraphs.restoreLogicalDag(
                        job, new HazelcastDeploymentPayloadCodec(service), loaders));
    }

    public static JobDAGInfo getJobDAGInfo(
            LogicalDag dag,
            JobImmutableInformation job,
            EngineConfig config,
            boolean physical,
            ExecutionAddress master,
            Set<ExecutionAddress> history) {
        return JobDAGInfo.from(
                JobGraphs.getJobDAGInfo(dag, job, config, physical, master, history));
    }

    private static LogicalDag asLegacyGraph(JobGraph<?, ?> graph) {
        LogicalDag legacy = LogicalDag.forWire(graph);
        graph.getLogicalVertexMap()
                .values()
                .forEach(
                        vertex ->
                                legacy.addLogicalVertex(
                                        new LogicalVertex(
                                                vertex.getVertexId(),
                                                vertex.getAction(),
                                                vertex.getParallelism())));
        return legacy;
    }
}
