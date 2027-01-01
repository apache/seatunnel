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
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SupportSchemaEvolution;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.core.starter.execution.SourceTableInfo;
import org.apache.seatunnel.translation.flink.schema.SchemaOperator;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AbstractSourceExecuteProcessorTest {

    @Test
    void testSchemaEvolutionRejectsDisabledCheckpointing() {
        Config pluginConfig = ConfigFactory.parseString("schema-changes.enabled = true");
        Config envConfig = ConfigFactory.parseString("job.mode = STREAMING");
        SupportSchemaEvolutionSource source = Mockito.mock(SupportSchemaEvolutionSource.class);

        TestSourceExecuteProcessor processor =
                createProcessor(source, pluginConfig, envConfig, false);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> processor.execute(Collections.emptyList()));
        assertEquals(
                "Flink streaming schema evolution requires checkpointing to be enabled.",
                exception.getMessage());
    }

    @Test
    void testSchemaEvolutionAttachesOperatorWhenCheckpointingEnabled() {
        Config pluginConfig = ConfigFactory.parseString("schema-changes.enabled = true");
        Config envConfig = ConfigFactory.parseString("job.mode = STREAMING");
        SupportSchemaEvolutionSource source = Mockito.mock(SupportSchemaEvolutionSource.class);
        Mockito.when(source.getPluginName()).thenReturn("MockCDC");

        TestSourceExecuteProcessor processor =
                createProcessor(source, pluginConfig, envConfig, true);

        List<DataStreamTableInfo> result = processor.execute(Collections.emptyList());
        assertEquals(1, result.size());
        assertTrue(result.get(0).isSchemaEvolutionEnabled());
    }

    @Test
    void testSchemaOperatorInheritsExplicitSourceParallelism() {
        Config pluginConfig =
                ConfigFactory.parseString("schema-changes.enabled = true\nparallelism = 1");
        Config envConfig = ConfigFactory.parseString("job.mode = STREAMING");
        SupportSchemaEvolutionSource source = Mockito.mock(SupportSchemaEvolutionSource.class);
        Mockito.when(source.getPluginName()).thenReturn("MockCDC");

        StreamExecutionEnvironment executionEnvironment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        executionEnvironment.setParallelism(4);
        executionEnvironment.enableCheckpointing(5000L);
        FlinkRuntimeEnvironment runtimeEnvironment = Mockito.mock(FlinkRuntimeEnvironment.class);
        Mockito.when(runtimeEnvironment.getStreamExecutionEnvironment())
                .thenReturn(executionEnvironment);
        JobContext jobContext = Mockito.mock(JobContext.class);
        Mockito.when(jobContext.getJobId()).thenReturn("test-job");

        TestSourceExecuteProcessor processor =
                new TestSourceExecuteProcessor(source, envConfig, pluginConfig, jobContext);
        processor.setRuntimeEnvironment(runtimeEnvironment);

        List<DataStreamTableInfo> result = processor.execute(Collections.emptyList());
        result.get(0).getDataStream().addSink(new SinkFunction<SeaTunnelRow>() {});

        StreamGraph streamGraph = executionEnvironment.getStreamGraph();
        StreamNode schemaNode =
                streamGraph.getStreamNodes().stream()
                        .filter(node -> "schema-evolution".equals(node.getOperatorName()))
                        .findFirst()
                        .orElse(null);

        assertNotNull(schemaNode);
        assertEquals(1, schemaNode.getParallelism());
    }

    @Test
    void testNonSchemaEvolutionJobAllowsDisabledCheckpointing() {
        Config pluginConfig = ConfigFactory.empty();
        Config envConfig = ConfigFactory.parseString("job.mode = STREAMING");
        SupportSchemaEvolutionSource source = Mockito.mock(SupportSchemaEvolutionSource.class);
        Mockito.when(source.getPluginName()).thenReturn("MockCDC");

        TestSourceExecuteProcessor processor =
                createProcessor(source, pluginConfig, envConfig, false);

        List<DataStreamTableInfo> result = processor.execute(Collections.emptyList());
        assertEquals(1, result.size());
        assertFalse(result.get(0).isSchemaEvolutionEnabled());
    }

    private static TestSourceExecuteProcessor createProcessor(
            SeaTunnelSource source,
            Config pluginConfig,
            Config envConfig,
            boolean checkpointingEnabled) {
        StreamExecutionEnvironment executionEnvironment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        if (checkpointingEnabled) {
            executionEnvironment.enableCheckpointing(5000L);
        }
        FlinkRuntimeEnvironment runtimeEnvironment = Mockito.mock(FlinkRuntimeEnvironment.class);
        Mockito.when(runtimeEnvironment.getStreamExecutionEnvironment())
                .thenReturn(executionEnvironment);
        JobContext jobContext = Mockito.mock(JobContext.class);
        Mockito.when(jobContext.getJobId()).thenReturn("test-job");

        TestSourceExecuteProcessor processor =
                new TestSourceExecuteProcessor(source, envConfig, pluginConfig, jobContext);
        processor.setRuntimeEnvironment(runtimeEnvironment);
        return processor;
    }

    private interface SupportSchemaEvolutionSource extends SeaTunnelSource, SupportSchemaEvolution {
        @Override
        default List<SchemaChangeType> supports() {
            return Collections.emptyList();
        }
    }

    private static final class TestSourceExecuteProcessor extends AbstractSourceExecuteProcessor {

        private TestSourceExecuteProcessor(
                SeaTunnelSource source,
                Config envConfig,
                Config pluginConfig,
                JobContext jobContext) {
            super(
                    Collections.emptyList(),
                    envConfig,
                    Collections.singletonList(pluginConfig),
                    jobContext);
            this.plugins.add(new SourceTableInfo(source, Collections.emptyList()));
        }

        @Override
        protected List<SourceTableInfo> initializePlugins(
                List<URL> jarPaths, List<? extends Config> pluginConfigs) {
            return new ArrayList<>();
        }

        @Override
        protected boolean supportsSinkFunctionFinish() {
            return true;
        }
    }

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
    void testBufferLimitsPropagateFromEnvAndAllowSourceOverride() {
        Config envConfig =
                ConfigFactory.parseString(
                        "job.mode = STREAMING\n"
                                + "schema-changes.buffer.max-records = 250000\n"
                                + "schema-changes.buffer.max-bytes = 134217728");
        Config sourceConfig =
                ConfigFactory.parseString(
                        "schema-changes.enabled = true\n"
                                + "schema-changes.buffer.max-records = 50000");

        assertEquals(50000, SchemaOperator.resolveBufferMaxRecords(sourceConfig, envConfig));
        assertEquals(134217728L, SchemaOperator.resolveBufferMaxBytes(sourceConfig, envConfig));

        Config invalidEnvConfig =
                ConfigFactory.parseString(
                        "job.mode = STREAMING\nschema-changes.buffer.max-records = 0");
        SupportSchemaEvolutionSource source = Mockito.mock(SupportSchemaEvolutionSource.class);
        TestSourceExecuteProcessor processor =
                createProcessor(
                        source,
                        ConfigFactory.parseString("schema-changes.enabled = true"),
                        invalidEnvConfig,
                        true);
        assertThrows(
                IllegalArgumentException.class, () -> processor.execute(Collections.emptyList()));
    }
}
