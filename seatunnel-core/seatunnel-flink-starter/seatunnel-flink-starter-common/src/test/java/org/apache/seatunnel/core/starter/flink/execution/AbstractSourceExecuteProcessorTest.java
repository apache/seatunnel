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
import org.apache.seatunnel.translation.flink.source.FlinkSourceReader;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AbstractSourceExecuteProcessorTest {

    @Test
    void testSourceFlowControlRequiresCheckpointingEnabled() {
        Config pluginConfig = ConfigFactory.parseString("schema-changes.enabled = true");
        Config envConfig = ConfigFactory.parseString("job.mode = STREAMING");
        SupportSchemaEvolutionSource source = Mockito.mock(SupportSchemaEvolutionSource.class);

        TestSourceExecuteProcessor disabledCheckpointProcessor =
                new TestSourceExecuteProcessor(envConfig, false);
        Config disabledResult =
                disabledCheckpointProcessor.enableSourceKeepAliveIfNeeded(
                        source, pluginConfig, envConfig);
        assertFalse(disabledResult.hasPath(FlinkSourceReader.SOURCE_FLOW_CONTROL_CONFIG));

        TestSourceExecuteProcessor enabledCheckpointProcessor =
                new TestSourceExecuteProcessor(envConfig, true);
        Config enabledResult =
                enabledCheckpointProcessor.enableSourceKeepAliveIfNeeded(
                        source, pluginConfig, envConfig);
        assertTrue(enabledResult.getBoolean(FlinkSourceReader.SOURCE_FLOW_CONTROL_CONFIG));
    }

    private interface SupportSchemaEvolutionSource extends SeaTunnelSource, SupportSchemaEvolution {
        @Override
        default List<SchemaChangeType> supports() {
            return Collections.emptyList();
        }
    }

    private static final class TestSourceExecuteProcessor extends AbstractSourceExecuteProcessor {
        private final boolean checkpointingEnabled;

        private TestSourceExecuteProcessor(Config envConfig, boolean checkpointingEnabled) {
            super(
                    Collections.emptyList(),
                    envConfig,
                    Collections.emptyList(),
                    Mockito.mock(JobContext.class));
            this.checkpointingEnabled = checkpointingEnabled;
        }

        @Override
        protected boolean isCheckpointingEnabled() {
            return checkpointingEnabled;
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
}
