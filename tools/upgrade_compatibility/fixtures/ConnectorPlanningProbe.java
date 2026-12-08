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

import java.io.UncheckedIOException;
import java.net.URL;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.classloader.JobClassLoaderService;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.JobDefinitionParser;
import org.apache.seatunnel.engine.serializer.java.JavaDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.dag.JobGraphs;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.TaskGroupDeployment;

/** Plans the scenario's external connectors in a JVM without the Hazelcast implementation. */
public final class ConnectorPlanningProbe {
    public static void main(String[] args) throws Exception {
        if (ClassLoader.getSystemResource("com/hazelcast/core/HazelcastInstance.class") != null) {
            throw new AssertionError("Hazelcast is on the planner classpath");
        }
        JobSettings settings = new JobSettings();
        settings.setJobContext(new JobContext(1L));
        JavaDeploymentPayloadCodec codec = JavaDeploymentPayloadCodec.INSTANCE;
        JobClassLoaderService loaders = new JobClassLoaderService(false, null);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try {
            JobDeployment job =
                    new JobDefinitionParser(args[0], new IdGenerator(), settings)
                            .parseJobGraph(loaders)
                            .deployment("isolated", RestoreMode.NONE, null, codec);
            JobDeployment received = codec.decode(codec.encode(job), JobDeployment.class, null);
            JobGraph<?, ?> descriptor =
                    codec.decode(received.getLogicalDagPayload(), JobGraph.class, null);
            JobGraph<?, ?> restored = JobGraphs.restoreLogicalDag(received, codec, loaders);
            if (!descriptor.getLogicalVertexMap().isEmpty()
                    || descriptor.getEdges().isEmpty()
                    || restored.getLogicalVertexMap().size()
                            != received.getLogicalVertexPayloads().size()
                    || restored.getLogicalVertexMap().size() < 2
                    || received.getJobId() != 1L) {
                throw new AssertionError(
                        "External connector vertices and edges did not survive deployment recovery");
            }
            TaskLocation task = new TaskLocation(new TaskGroupLocation(1L, 3, 2L), 4, 5);
            SourceAction<?, ?, ?> source =
                    (SourceAction<?, ?, ?>)
                            restored.getLogicalVertexMap().values().stream()
                                    .map(vertex -> vertex.getAction())
                                    .filter(SourceAction.class::isInstance)
                                    .findFirst()
                                    .orElseThrow();
            SourceSplitEnumeratorTask<?> enumerator =
                    new SourceSplitEnumeratorTask<>(1L, task, source);
            TaskGroupDeployment group =
                    new TaskGroupDeployment(
                            1L,
                            9L,
                            TaskGroupType.DEFAULT,
                            task.getTaskGroupLocation(),
                            "source coordinator",
                            Collections.singletonList(codec.encode(enumerator)),
                            Collections.singletonList(source.getJarUrls()),
                            Collections.singletonList(source.getConnectorJarIdentifiers()));
            TaskGroupDeployment delivered =
                    codec.decode(codec.encode(group), TaskGroupDeployment.class, null);
            Set<URL> jars = delivered.getJars().get(0);
            ClassLoader workerLoader = loaders.getClassLoader(1L, jars);
            try {
                Task workerTask =
                        codec.decode(delivered.getTaskPayloads().get(0), Task.class, workerLoader);
                Class<?> plugin = workerLoader.loadClass(source.getSource().getClass().getName());
                if (!(workerTask instanceof SourceSplitEnumeratorTask)
                        || workerTask.getTaskID() != task.getTaskID()
                        || !jars.contains(
                                plugin.getProtectionDomain().getCodeSource().getLocation())) {
                    throw new AssertionError(
                            "Worker did not restore its task using the source connector JAR");
                }
            } finally {
                loaders.releaseClassLoader(1L, jars);
            }
            byte[] encoded = codec.encode(task);
            if (!task.equals(codec.decode(encoded, TaskLocation.class, original))) {
                throw new AssertionError("Worker task identity changed");
            }
            try {
                codec.decode(
                        Arrays.copyOf(encoded, 7),
                        TaskLocation.class,
                        new ClassLoader(original) {});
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
