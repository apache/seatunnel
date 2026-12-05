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

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.parse.JobDefinitionParser;
import org.apache.seatunnel.engine.core.classloader.JobClassLoaderService;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.server.dag.JobGraphs;
import org.apache.seatunnel.engine.serializer.java.JavaDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import java.io.UncheckedIOException;
import java.util.Arrays;

/** Plans the scenario's external connectors in a JVM without the Hazelcast implementation. */
public final class ConnectorPlanningProbe {
    public static void main(String[] args) {
        if (ClassLoader.getSystemResource("com/hazelcast/core/HazelcastInstance.class") != null) {
            throw new AssertionError("Hazelcast is on the planner classpath");
        }
        JobSettings settings = new JobSettings();
        settings.setJobContext(new JobContext(1L));
        JavaDeploymentPayloadCodec codec = JavaDeploymentPayloadCodec.INSTANCE;
        JobClassLoaderService loaders = new JobClassLoaderService(false, null);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try {
            JobDeployment job = new JobDefinitionParser(args[0], new IdGenerator(), settings)
                    .parseJobGraph(loaders).deployment("isolated", RestoreMode.NONE, null, codec);
            JobDeployment received = codec.decode(codec.encode(job), JobDeployment.class, null);
            JobGraph<?, ?> descriptor = codec.decode(received.getLogicalDagPayload(), JobGraph.class, null);
            JobGraph<?, ?> restored = JobGraphs.restoreLogicalDag(received, codec, loaders);
            if (!descriptor.getLogicalVertexMap().isEmpty() || descriptor.getEdges().isEmpty()
                    || restored.getLogicalVertexMap().size() != received.getLogicalVertexPayloads().size()
                    || restored.getLogicalVertexMap().size() < 2 || received.getJobId() != 1L) {
                throw new AssertionError("External connector vertices and edges did not survive deployment recovery");
            }
            TaskLocation task = new TaskLocation(new TaskGroupLocation(1L, 3, 2L), 4, 5);
            byte[] encoded = codec.encode(task);
            if (!task.equals(codec.decode(encoded, TaskLocation.class, original))) {
                throw new AssertionError("Worker task identity changed");
            }
            try {
                codec.decode(Arrays.copyOf(encoded, 7), TaskLocation.class, new ClassLoader(original) {});
                throw new AssertionError("Accepted a truncated task deployment");
            } catch (UncheckedIOException expected) {
                if (Thread.currentThread().getContextClassLoader() != original) {
                    throw new AssertionError("Failed task deserialization leaked its class loader");
                }
            }
        } finally {
            loaders.close();
        }
    }
}
