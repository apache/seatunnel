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
import org.apache.seatunnel.shade.org.apache.commons.lang3.SerializationUtils;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.RuntimeJobConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.connector.TableTransform;
import org.apache.seatunnel.api.table.factory.TableTransformFactory;
import org.apache.seatunnel.api.table.factory.TableTransformFactoryContext;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.translation.flink.schema.SchemaEvolutionControlMessage;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransformExecuteProcessorTest {

    @Test
    void readsDynamicKeysAfterFunctionSerialization() throws Exception {
        JobContext context =
                JobContext.forSubmission(
                        RuntimeJobConfig.fromConfig(
                                ConfigFactory.parseString(
                                        "env { routes { east = alpha, west = beta } }")));
        TrackingMapTransform transform = new TrackingMapTransform(new LifecycleTracker());
        TableTransformFactory factory =
                new TableTransformFactory() {
                    @Override
                    public String factoryIdentifier() {
                        return "routes";
                    }

                    @Override
                    public OptionRule optionRule() {
                        return OptionRule.builder().build();
                    }

                    @Override
                    @SuppressWarnings("unchecked")
                    public <T> TableTransform<T> createTransform(
                            TableTransformFactoryContext factoryContext) {
                        return () -> (SeaTunnelTransform<T>) transform;
                    }
                };
        TransformExecuteProcessor processor =
                new TransformExecuteProcessor(
                        Collections.emptyList(),
                        ConfigFactory.empty(),
                        Collections.singletonList(ConfigFactory.empty()),
                        context) {
                    @Override
                    protected List<TableTransformFactory> initializePlugins(
                            List<URL> jars, List<? extends Config> configs) {
                        return Collections.singletonList(factory);
                    }

                    @Override
                    protected DataStream<SeaTunnelRow> flinkTransform(
                            SeaTunnelTransform plugin, DataStream<SeaTunnelRow> input) {
                        Assertions.assertSame(transform, plugin);
                        return input;
                    }
                };
        processor.execute(
                Collections.singletonList(
                        new DataStreamTableInfo(null, Collections.emptyList(), "input")));
        // Only the deserialized function should see the rows, as it would on a task manager.
        TransformExecuteProcessor.TransformMapFunction function =
                SerializationUtils.clone(
                        new TransformExecuteProcessor.TransformMapFunction(transform));
        function.open(new Configuration());
        Assertions.assertEquals(
                "alpha", function.map(new SeaTunnelRow(new Object[] {"east"})).getField(0));
        Assertions.assertEquals(
                "beta", function.map(new SeaTunnelRow(new Object[] {"west"})).getField(0));
        function.close();
    }

    @Test
    void mapFunctionPropagatesLifecycleExactlyOnce() {
        LifecycleTracker tracker = new LifecycleTracker();
        TransformExecuteProcessor.TransformMapFunction function =
                new TransformExecuteProcessor.TransformMapFunction(
                        new TrackingMapTransform(tracker));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});

        function.open(new Configuration());
        function.open(new Configuration());
        Assertions.assertSame(row, function.map(row));
        function.close();
        function.close();

        Assertions.assertEquals(1, tracker.openCount);
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void flatMapFunctionPropagatesLifecycleExactlyOnce() throws Exception {
        LifecycleTracker tracker = new LifecycleTracker();
        TransformExecuteProcessor.ArrayFlatMap function =
                new TransformExecuteProcessor.ArrayFlatMap(new TrackingFlatMapTransform(tracker));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});
        List<SeaTunnelRow> output = new ArrayList<>();

        function.open(new Configuration());
        function.open(new Configuration());
        function.flatMap(row, new ListCollector<>(output));
        function.close();
        function.close();

        Assertions.assertEquals(Collections.singletonList(row), output);
        Assertions.assertEquals(1, tracker.openCount);
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void closeFailureDoesNotEscapeLifecycleCallback() {
        LifecycleTracker tracker = new LifecycleTracker();
        tracker.failOnClose = true;
        TransformExecuteProcessor.TransformMapFunction function =
                new TransformExecuteProcessor.TransformMapFunction(
                        new TrackingMapTransform(tracker));

        function.open(new Configuration());
        Assertions.assertDoesNotThrow(function::close);
        Assertions.assertDoesNotThrow(function::close);

        Assertions.assertEquals(1, tracker.closeCount);
    }

    private static class LifecycleTracker implements Serializable {
        private int openCount;
        private int closeCount;
        private boolean failOnClose;
    }

    private abstract static class TrackingTransform implements Serializable {
        protected final LifecycleTracker tracker;

        private TrackingTransform(LifecycleTracker tracker) {
            this.tracker = tracker;
        }

        public String getPluginName() {
            return "lifecycle-test";
        }

        public void open() {
            tracker.openCount++;
        }

        public CatalogTable getProducedCatalogTable() {
            return null;
        }

        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.emptyList();
        }

        public void close() {
            tracker.closeCount++;
            if (tracker.failOnClose) {
                throw new RuntimeException("expected close failure");
            }
        }
    }

    private static class TrackingMapTransform extends TrackingTransform
            implements SeaTunnelMapTransform<SeaTunnelRow> {

        private TrackingMapTransform(LifecycleTracker tracker) {
            super(tracker);
        }

        private RuntimeJobConfig routes;

        @Override
        public void setRuntimeJobConfig(RuntimeJobConfig config) {
            routes = config.get("env").get("routes");
        }

        @Override
        public SeaTunnelRow map(SeaTunnelRow row) {
            if (routes != null) {
                row.setField(0, routes.get((String) row.getField(0)).scalar());
            }
            return row;
        }
    }

    private static class TrackingFlatMapTransform extends TrackingTransform
            implements SeaTunnelFlatMapTransform<SeaTunnelRow> {

        private TrackingFlatMapTransform(LifecycleTracker tracker) {
            super(tracker);
        }

        @Override
        public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
            return Collections.singletonList(row);
        }
    }

    private static final String FIRST_SCHEMA_CHANGE_ID = "producer-1#1";
    private static final String SECOND_SCHEMA_CHANGE_ID = "producer-1#2";

    @Test
    void testReplacementRowRetainsSchemaDependency() {
        SeaTunnelRow input = new SeaTunnelRow(new Object[] {"before"});
        Map<String, Object> options = new HashMap<>();
        options.put(
                SchemaEvolutionControlMessage.REQUIRED_SCHEMA_CHANGE_ID, FIRST_SCHEMA_CHANGE_ID);
        input.setOptions(options);

        SeaTunnelRow result =
                TransformExecuteProcessor.mapRow(new TestingMapTransform(false), input);

        assertEquals("after", result.getField(0));
        assertEquals(
                FIRST_SCHEMA_CHANGE_ID,
                SchemaEvolutionControlMessage.requiredSchemaChangeId(result));
    }

    @Test
    void testFilteredSchemaEventRetainsDependencyIdAsNoopMarker() {
        AlterTableAddColumnEvent event =
                AlterTableAddColumnEvent.add(
                        TableIdentifier.of("catalog", "database", "table"),
                        PhysicalColumn.of(
                                "added_col", BasicType.STRING_TYPE, 64L, true, null, null));
        SeaTunnelRow schemaRow = new SeaTunnelRow(0);
        Map<String, Object> options = new HashMap<>();
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_BROADCAST, event);
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_ID, SECOND_SCHEMA_CHANGE_ID);
        schemaRow.setOptions(options);

        SeaTunnelRow result =
                TransformExecuteProcessor.mapRow(new TestingMapTransform(true), schemaRow);

        assertTrue(SchemaEvolutionControlMessage.isFilteredSchemaChange(result));
        assertEquals(SECOND_SCHEMA_CHANGE_ID, SchemaEvolutionControlMessage.schemaChangeId(result));
    }

    private static final class TestingMapTransform implements SeaTunnelMapTransform<SeaTunnelRow> {
        private final boolean filterSchemaEvent;

        private TestingMapTransform(boolean filterSchemaEvent) {
            this.filterSchemaEvent = filterSchemaEvent;
        }

        @Override
        public SeaTunnelRow map(SeaTunnelRow row) {
            return new SeaTunnelRow(new Object[] {"after"});
        }

        @Override
        public SchemaChangeEvent mapSchemaChangeEvent(SchemaChangeEvent schemaChangeEvent) {
            return filterSchemaEvent ? null : schemaChangeEvent;
        }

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
            return "test";
        }
    }
}
