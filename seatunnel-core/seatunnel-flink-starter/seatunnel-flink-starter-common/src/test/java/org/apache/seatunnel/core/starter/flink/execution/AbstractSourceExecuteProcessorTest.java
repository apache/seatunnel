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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SupportSchemaEvolution;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.core.starter.execution.SourceTableInfo;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;

import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.net.URL;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AbstractSourceExecuteProcessorTest {

    @Test
    void testSchemaEvolutionUsesSingleIncrementalReaderByDefault() {
        assertDoesNotThrow(
                () ->
                        AbstractSourceExecuteProcessor
                                .validateSchemaEvolutionIncrementalParallelism(
                                        ConfigFactory.empty()));
    }

    @Test
    void testSchemaEvolutionAcceptsOneIncrementalReader() {
        Config config = ConfigFactory.parseString("incremental.parallelism = 1");

        assertDoesNotThrow(
                () ->
                        AbstractSourceExecuteProcessor
                                .validateSchemaEvolutionIncrementalParallelism(config));
    }

    @Test
    void testSchemaEvolutionRejectsMultipleIncrementalReaders() {
        Config config = ConfigFactory.parseString("incremental.parallelism = 2");

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                AbstractSourceExecuteProcessor
                                        .validateSchemaEvolutionIncrementalParallelism(config));
        assertEquals(
                "Flink CDC schema evolution requires incremental.parallelism = 1, but was 2. "
                        + "Multiple incremental readers are not supported by the Flink "
                        + "schema-evolution protocol.",
                exception.getMessage());
    }

    @Test
    void testSchemaOperatorInheritsExplicitSourceParallelism() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(4);
        FlinkRuntimeEnvironment runtimeEnvironment = mock(FlinkRuntimeEnvironment.class);
        when(runtimeEnvironment.getStreamExecutionEnvironment()).thenReturn(environment);

        Config envConfig = ConfigFactory.parseString("job.mode = \"STREAMING\"");
        Config sourceConfig =
                ConfigFactory.parseString(
                        "plugin_name = \"TestCdc\"\n"
                                + "plugin_output = \"src\"\n"
                                + "parallelism = 1\n"
                                + "schema-changes.enabled = true");

        AbstractSourceExecuteProcessor processor =
                new AbstractSourceExecuteProcessor(
                        Collections.emptyList(),
                        envConfig,
                        Collections.singletonList(sourceConfig),
                        new JobContext()) {
                    @Override
                    protected List<SourceTableInfo> initializePlugins(
                            List<URL> jarPaths, List<? extends Config> pluginConfigs) {
                        return Collections.singletonList(
                                new SourceTableInfo(
                                        new SchemaEvolutionTestSource(), Collections.emptyList()));
                    }
                };
        processor.setRuntimeEnvironment(runtimeEnvironment);

        List<DataStreamTableInfo> outputs = processor.execute(Collections.emptyList());
        outputs.get(0).getDataStream().addSink(new SinkFunction<SeaTunnelRow>() {});

        StreamGraph streamGraph = environment.getStreamGraph();
        StreamNode schemaNode =
                streamGraph.getStreamNodes().stream()
                        .filter(node -> "schema-evolution".equals(node.getOperatorName()))
                        .findFirst()
                        .orElse(null);

        assertNotNull(schemaNode);
        assertEquals(1, schemaNode.getParallelism());
    }

    private static final class SchemaEvolutionTestSource
            implements SeaTunnelSource<SeaTunnelRow, SourceSplit, Serializable>,
                    SupportSchemaEvolution {

        @Override
        public String getPluginName() {
            return "TestCdc";
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.UNBOUNDED;
        }

        @Override
        public SourceReader<SeaTunnelRow, SourceSplit> createReader(
                SourceReader.Context readerContext) {
            return null;
        }

        @Override
        public SourceSplitEnumerator<SourceSplit, Serializable> createEnumerator(
                SourceSplitEnumerator.Context<SourceSplit> enumeratorContext) {
            return null;
        }

        @Override
        public SourceSplitEnumerator<SourceSplit, Serializable> restoreEnumerator(
                SourceSplitEnumerator.Context<SourceSplit> enumeratorContext,
                Serializable checkpointState) {
            return null;
        }

        @Override
        public List<SchemaChangeType> supports() {
            return Collections.singletonList(SchemaChangeType.ADD_COLUMN);
        }
    }
}
