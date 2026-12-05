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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValueFactory;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.ImmutablePair;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.core.starter.utils.ConfigBuilder;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.logical.JobGraph;
import org.apache.seatunnel.engine.core.dag.logical.JobGraphVertex;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDagGenerator;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.JobDefinitionParser;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.jar.JarOutputStream;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class LogicalDagGeneratorTest {
    @Test
    public void testLogicalGenerator() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fakesource_to_file_complex.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("fake_to_file");
        jobConfig.setJobContext(new JobContext());

        IdGenerator idGenerator = new IdGenerator();
        ImmutablePair<List<Action>, Set<URL>> immutablePair =
                new MultipleTableJobConfigParser(filePath, idGenerator, jobConfig).parse(null);

        LogicalDagGenerator logicalDagGenerator =
                new LogicalDagGenerator(immutablePair.getLeft(), jobConfig, idGenerator);
        LogicalDag logicalDag = logicalDagGenerator.generate();
        ObjectNode logicalDagJson = logicalDag.getLogicalDagAsJson();
        String result =
                "{\"vertices\":[{\"id\":1,\"name\":\"Source[0]-FakeSource(id=1)\",\"parallelism\":3},{\"id\":2,\"name\":\"Source[1]-FakeSource(id=2)\",\"parallelism\":3},{\"id\":3,\"name\":\"Sink[0]-LocalFile-fake(id=3)\",\"parallelism\":3}],\"edges\":[{\"inputVertex\":\"Source[0]-FakeSource\",\"targetVertex\":\"Sink[0]-LocalFile-fake\"},{\"inputVertex\":\"Source[1]-FakeSource\",\"targetVertex\":\"Sink[0]-LocalFile-fake\"}]}";
        Assertions.assertEquals(result, logicalDagJson.toString());
    }

    @Test
    public void memberPlanIncludesEnvironmentJarsOnEveryVertex(@TempDir Path dir) throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        Path jar = dir.resolve("shared.jar");
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar))) {
            out.finish();
        }
        URL shared = jar.toUri().toURL();
        String file = ContentFormatUtilTest.getResource("/batch_fakesource_to_file_complex.conf");
        Config config = ConfigBuilder.of(file);
        Config env =
                config.getConfig("env")
                        .withValue("jars", ConfigValueFactory.fromAnyRef(shared.toString()));
        config = config.withValue("env", env.root());
        JobSettings settings = new JobSettings();
        settings.setJobContext(new JobContext(42L));
        JobDefinitionParser parser =
                new JobDefinitionParser(
                        config,
                        new IdGenerator(),
                        settings,
                        new ArrayList<>(),
                        false,
                        List.of(),
                        new MetadataConfig());
        DeploymentPayloadCodec codec = mock(DeploymentPayloadCodec.class);
        JobDeployment job =
                parser.parseJobGraph(null).deployment("test", RestoreMode.NONE, null, codec);
        Assertions.assertTrue(job.getPluginJarsUrls().contains(shared));
        Assertions.assertEquals(3, job.getLogicalVertexJarsList().size());
        job.getLogicalVertexJarsList()
                .forEach(jars -> Assertions.assertTrue(jars.contains(shared)));

        ArgumentCaptor<Object> values = ArgumentCaptor.forClass(Object.class);
        verify(codec, times(4)).encode(values.capture());
        List<Object> encoded = values.getAllValues();
        for (int i = 0; i < 3; i++) {
            Assertions.assertEquals(JobGraphVertex.class, encoded.get(i).getClass());
        }
        Assertions.assertEquals(JobGraph.class, encoded.get(3).getClass());
    }
}
