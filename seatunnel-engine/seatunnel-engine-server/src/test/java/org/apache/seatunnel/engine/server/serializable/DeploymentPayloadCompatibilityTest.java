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

package org.apache.seatunnel.engine.server.serializable;

import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.dag.actions.AbstractAction;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.core.dag.logical.JobGraphEdge;
import org.apache.seatunnel.engine.core.dag.logical.JobGraphGenerator;
import org.apache.seatunnel.engine.core.dag.logical.JobGraphVertex;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDagGenerator;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.TaskGroupDeployment;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import javax.tools.ToolProvider;

import java.io.InputStream;
import java.io.Serializable;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DeploymentPayloadCompatibilityTest {
    @Test
    void readAndWriteReleasedJobTaskAndRecordBytes() throws Exception {
        Properties originals = new Properties();
        try (InputStream in =
                getClass().getResourceAsStream("/compatibility/3.1.0/deployment.properties")) {
            assertNotNull(in);
            originals.load(in);
        }
        InternalSerializationService service =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            HazelcastDeploymentPayloadCodec codec = new HazelcastDeploymentPayloadCodec(service);
            byte[] jobBytes = bytes(originals, "job");
            JobImmutableInformation job =
                    codec.decode(jobBytes, JobImmutableInformation.class, null);
            assertEquals(42L, job.getJobId());
            assertNotNull(codec.decode(job.getLogicalDagPayload(), LogicalDag.class, null));
            assertEquals(
                    23L,
                    codec.decode(
                                    job.getLogicalVertexPayloads().get(0),
                                    LogicalVertex.class,
                                    getClass().getClassLoader())
                            .getVertexId()
                            .longValue());
            assertArrayEquals(jobBytes, codec.encode(job));

            for (ConnectorJarType type : ConnectorJarType.values()) {
                byte[] archiveBytes = bytes(originals, type.name());
                ConnectorJar restored = codec.decode(archiveBytes, ConnectorJar.class, null);
                assertEquals(type, restored.getType());
                assertArrayEquals(new byte[] {7}, restored.getConnectorJarID());
                assertArrayEquals(new byte[] {3, 2, 1}, restored.getData());
                ConnectorJar created =
                        ConnectorJar.createConnectorJar(
                                new byte[] {7}, type, new byte[] {3, 2, 1}, "plugin.jar");
                assertArrayEquals(archiveBytes, codec.encode(created));
            }

            byte[] taskBytes = bytes(originals, "tasks");
            TaskGroupImmutableInformation group =
                    codec.decode(taskBytes, TaskGroupImmutableInformation.class, null);
            assertEquals(997L, group.getExecutionId());
            TaskLocation location =
                    codec.decode(group.getTaskPayloads().get(0), TaskLocation.class, null);
            assertEquals(3, location.getTaskIndex());
            assertArrayEquals(
                    taskBytes,
                    codec.encode(codec.decode(taskBytes, TaskGroupDeployment.class, null)));
            assertArrayEquals(taskBytes, codec.encode(group));
            assertArrayEquals(
                    taskBytes,
                    codec.encode(TaskGroupImmutableInformation.forWire(group.deployment())));

            byte[] recordBytes = bytes(originals, "record");
            Record<?> record = codec.decode(recordBytes, Record.class, null);
            SeaTunnelRow row = (SeaTunnelRow) record.getData();
            assertArrayEquals(new Object[] {"cross", 42L}, row.getFields());
            assertArrayEquals(recordBytes, codec.encode(record));

            ClassLoader previous = Thread.currentThread().getContextClassLoader();
            ClassLoader pluginLoader = new ClassLoader(previous) {};
            assertThrows(
                    ClassCastException.class,
                    () -> codec.decode(taskBytes, LogicalDag.class, pluginLoader));
            assertSame(previous, Thread.currentThread().getContextClassLoader());
        } finally {
            service.dispose();
        }
    }

    @Test
    void encodeEngineGraphAndDeploymentWithReleasedSerializerIds() {
        InternalSerializationService service =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            HazelcastDeploymentPayloadCodec codec = new HazelcastDeploymentPayloadCodec(service);
            JobSettings settings = new JobSettings();
            settings.setName("engine graph");
            JobGraph<JobGraphVertex, JobGraphEdge<JobGraphVertex>> graph =
                    new JobGraph<>(settings, new IdGenerator());
            graph.addEdge(new JobGraphEdge<>(13L, 14L));
            JobGraphVertex vertex = new JobGraphVertex(13L, null, 2);
            assertArrayEquals(
                    service.toData(new LogicalVertex(13L, null, 2)).toByteArray(),
                    codec.encode(vertex));
            JobDeployment submitted =
                    new JobDeployment(
                            42L,
                            "test",
                            RestoreMode.CHECKPOINT,
                            10L,
                            graph,
                            Collections.emptyList(),
                            Collections.emptyList(),
                            codec);
            JobImmutableInformation legacy =
                    service.toObject(HazelcastDeploymentPayloadCodec.data(codec.encode(submitted)));
            assertEquals(10L, legacy.getRestoreSourceJobId());
            assertEquals("engine graph", legacy.getJobConfig().getName());
            LogicalDag restored = service.toObject(legacy.getLogicalDag());
            assertEquals("engine graph", restored.getJobConfig().getName());
            assertEquals(13L, restored.getEdges().iterator().next().getInputVertexId());
            assertEquals(14L, restored.getEdges().iterator().next().getTargetVertexId());
        } finally {
            service.dispose();
        }
    }

    @Test
    void memberGraphMatchesTheReleasedDagAndVertexPayloads() throws Exception {
        Action source = new TestAction(1, "source", new URL("file:/source.jar"));
        Action first = new TestAction(2, "first", new URL("file:/first.jar"));
        Action second = new TestAction(3, "second", new URL("file:/second.jar"));
        source.setParallelism(2);
        first.addUpstream(source);
        second.addUpstream(source);
        List<Action> roots = List.of(second, first);
        IdGenerator ids = new IdGenerator();
        LogicalDag legacy = new LogicalDagGenerator(roots, new JobConfig(), ids, true).generate();
        JobGraph<?, ?> graph = JobGraphGenerator.generate(roots, new JobSettings(), ids, true);
        assertEquals(JobGraph.class, graph.getClass());
        assertEquals(List.of(1L, 3L, 2L), List.copyOf(graph.getLogicalVertexMap().keySet()));

        InternalSerializationService service =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            HazelcastDeploymentPayloadCodec codec = new HazelcastDeploymentPayloadCodec(service);
            JobDeployment job =
                    new JobDeployment(
                            42L,
                            "test",
                            RestoreMode.CHECKPOINT,
                            7L,
                            graph,
                            List.of(),
                            List.of(),
                            codec);
            assertArrayEquals(service.toData(legacy).toByteArray(), job.getLogicalDagPayload());
            int index = 0;
            for (LogicalVertex vertex : legacy.getLogicalVertexMap().values()) {
                assertArrayEquals(
                        service.toData(vertex).toByteArray(),
                        job.getLogicalVertexPayloads().get(index));
                assertEquals(
                        vertex.getAction().getJarUrls(), job.getLogicalVertexJarsList().get(index));
                index++;
            }
        } finally {
            service.dispose();
        }
    }

    private static final class TestAction extends AbstractAction {
        private static final long serialVersionUID = 1L;

        private TestAction(long id, String name, URL jar) {
            super(id, name, Set.of(jar), Set.of());
        }
    }

    @Test
    void restoresConnectorOnlyClassWithTheWorkerLoader(@TempDir Path plugin) throws Exception {
        // This class must be absent from the Maven test classpath, as a real connector jar is.
        Path source = plugin.resolve("ConnectorDeployment.java");
        Files.writeString(
                source,
                "public final class ConnectorDeployment implements java.io.Serializable {"
                        + " private static final long serialVersionUID = 7L; }");
        assertEquals(
                0,
                ToolProvider.getSystemJavaCompiler()
                        .run(
                                null,
                                null,
                                null,
                                "-proc:none",
                                "-d",
                                plugin.toString(),
                                source.toString()));
        URL[] urls = {plugin.toUri().toURL()};
        ClassLoader parent = ClassLoader.getPlatformClassLoader();
        InternalSerializationService service =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try (URLClassLoader submitter = new URLClassLoader(urls, parent);
                URLClassLoader worker = new URLClassLoader(urls, parent)) {
            Object original =
                    submitter.loadClass("ConnectorDeployment").getConstructor().newInstance();
            HazelcastDeploymentPayloadCodec codec = new HazelcastDeploymentPayloadCodec(service);
            ClassLoader caller = Thread.currentThread().getContextClassLoader();
            Object restored = codec.decode(codec.encode(original), Serializable.class, worker);
            assertSame(worker, restored.getClass().getClassLoader());
            assertSame(caller, Thread.currentThread().getContextClassLoader());
        } finally {
            service.dispose();
        }
    }

    private static byte[] bytes(Properties originals, String name) {
        return Base64.getDecoder().decode(originals.getProperty(name));
    }
}
