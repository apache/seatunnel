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

package org.apache.seatunnel.engine.server.dag.execution;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.connectors.seatunnel.console.sink.ConsoleSink;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeSource;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.dag.actions.TransformAction;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDagGenerator;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class ExecutionPlanGeneratorTest {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testUnionWithIndependentPipeline(boolean independentFirst) {
        // ExecutionPlanGenerator sorts logical edges by their input vertex ID.
        FakeSource source =
                new FakeSource(
                        ReadonlyConfig.fromConfig(
                                ConfigFactory.parseString("schema { fields { id = int } }")));
        ConsoleSink sink =
                new ConsoleSink(
                        source.getProducedCatalogTables().get(0),
                        ReadonlyConfig.fromMap(Collections.emptyMap()));
        Action a = source(2L, "A", source);
        Action b = source(3L, "B", source);
        Action c = source(independentFirst ? 1L : 4L, "C", source);
        Action sharedSink = sink(5L, "S", sink, a, b);
        Action independentSink = sink(6L, "T", sink, c);
        LogicalDag dag =
                new LogicalDagGenerator(
                                Arrays.asList(sharedSink, independentSink),
                                new JobConfig(),
                                new IdGenerator())
                        .generate();

        List<Pipeline> pipelines =
                new ExecutionPlanGenerator(dag, new JobImmutableInformation(), new EngineConfig())
                        .generate()
                        .getPipelines();

        Assertions.assertEquals(3, pipelines.size());
        Set<Long> vertexIds = new HashSet<>();
        Set<String> paths = new HashSet<>();
        for (int i = 0; i < pipelines.size(); i++) {
            Pipeline pipeline = pipelines.get(i);
            Assertions.assertEquals(i + 1, pipeline.getId());
            Assertions.assertEquals(1, pipeline.getEdges().size());
            Assertions.assertEquals(2, pipeline.getVertexes().size());
            for (ExecutionVertex vertex : pipeline.getVertexes().values()) {
                Assertions.assertTrue(vertexIds.add(vertex.getVertexId()), "Duplicate vertex ID");
                Assertions.assertEquals(vertex.getVertexId(), vertex.getAction().getId());
            }
            ExecutionEdge edge = pipeline.getEdges().get(0);
            String prefix = "pipeline-" + pipeline.getId() + " ";
            paths.add(
                    edge.getLeftVertex().getAction().getName().replace(prefix, "")
                            + "->"
                            + edge.getRightVertex().getAction().getName().replace(prefix, ""));
        }
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("[A]->[S]", "[B]->[S]", "[C]->[T]")), paths);
    }

    private static Action source(long id, String name, FakeSource source) {
        return new SourceAction<>(id, name, source, Collections.emptySet(), Collections.emptySet());
    }

    private static Action sink(long id, String name, ConsoleSink sink, Action... inputs) {
        return new SinkAction<>(
                id,
                name,
                Arrays.asList(inputs),
                sink,
                Collections.emptySet(),
                Collections.emptySet());
    }

    @Test
    public void testComputeChainedTransformVertexIdUsesMinIdAndNotAdvanceGenerator() {
        IdGenerator idGenerator = new IdGenerator();

        SeaTunnelTransform<?> dummyTransform =
                new SeaTunnelTransform<Object>() {
                    @Override
                    public CatalogTable getProducedCatalogTable() {
                        return null;
                    }

                    @Override
                    public List<CatalogTable> getProducedCatalogTables() {
                        return Collections.emptyList();
                    }

                    @Override
                    public String getPluginName() {
                        return "dummy";
                    }
                };

        ExecutionVertex v10 =
                new ExecutionVertex(
                        10L,
                        new TransformAction(
                                10L,
                                "t1",
                                (SeaTunnelTransform<?>) dummyTransform,
                                Collections.emptySet(),
                                Collections.<ConnectorJarIdentifier>emptySet()),
                        1);
        ExecutionVertex v8 =
                new ExecutionVertex(
                        8L,
                        new TransformAction(
                                8L,
                                "t2",
                                (SeaTunnelTransform<?>) dummyTransform,
                                Collections.emptySet(),
                                Collections.<ConnectorJarIdentifier>emptySet()),
                        1);
        List<ExecutionVertex> vertices = Arrays.asList(v10, v8);

        long id = ExecutionPlanGenerator.computeChainedTransformVertexId(vertices, idGenerator);
        Assertions.assertEquals(8L, id);

        // Should not have advanced the generator when min is present.
        Assertions.assertEquals(1L, idGenerator.getNextId());
    }

    @Test
    public void testComputeChainedTransformVertexIdUsesGeneratorWhenEmpty() {
        IdGenerator idGenerator = new IdGenerator();
        long id =
                ExecutionPlanGenerator.computeChainedTransformVertexId(
                        Collections.emptyList(), idGenerator);
        Assertions.assertEquals(1L, id);
    }
}
