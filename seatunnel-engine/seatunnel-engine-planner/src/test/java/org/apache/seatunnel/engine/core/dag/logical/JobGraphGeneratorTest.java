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

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValueFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.core.starter.utils.ConfigBuilder;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.job.JobDeployment;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.JobDefinitionParser;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.jar.JarOutputStream;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class JobGraphGeneratorTest {

    @Test
    public void memberPlanIncludesEnvironmentJarsOnEveryVertex(@TempDir Path dir) throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        Path jar = dir.resolve("shared.jar");
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar))) {
            out.finish();
        }
        URL shared = jar.toUri().toURL();
        String file =
                Paths.get("src/test/resources", "batch_fakesource_to_file_complex.conf").toString();
        Config config = ConfigBuilder.of(file);
        Config env =
                config.getConfig("env")
                        .withValue("jars", ConfigValueFactory.fromAnyRef(shared.toString()));
        config = config.withValue("env", env.root());
        JobSettings settings = new JobSettings();
        settings.setJobContext(new JobContext(42L));
        DeploymentPayloadCodec codec = mock(DeploymentPayloadCodec.class);
        JobDeployment job;
        try (JobDefinitionParser parser =
                new JobDefinitionParser(config, new IdGenerator(), settings)) {
            job = parser.parseJobGraph(null).deployment("test", RestoreMode.NONE, null, codec);
        }
        Files.delete(jar);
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
