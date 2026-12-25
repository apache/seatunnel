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

package org.apache.seatunnel.core.starter.spark.execution;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.org.apache.commons.lang3.SerializationUtils;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.RuntimeJobConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.connector.TableTransform;
import org.apache.seatunnel.api.table.factory.TableTransformFactory;
import org.apache.seatunnel.api.table.factory.TableTransformFactoryContext;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.translation.spark.execution.DatasetTableInfo;
import org.apache.seatunnel.translation.spark.execution.MultiTableManager;

import org.apache.spark.TaskContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRow;
import org.apache.spark.util.TaskCompletionListener;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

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
                        null, context, Collections.singletonList(ConfigFactory.empty())) {
                    @Override
                    protected List<TableTransformFactory> initializePlugins(
                            List<? extends Config> configs) {
                        return Collections.singletonList(factory);
                    }

                    @Override
                    Dataset<Row> sparkTransform(SeaTunnelTransform plugin, DatasetTableInfo input) {
                        Assertions.assertSame(transform, plugin);
                        return input.getDataset();
                    }
                };
        processor.execute(
                Collections.singletonList(
                        new DatasetTableInfo(null, Collections.emptyList(), "input")));
        TaskContext task = mock(TaskContext.class);
        ArgumentCaptor<TaskCompletionListener> listener = registerCompletionListener(task);
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("catalog", "database", "input"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "route",
                                                BasicType.STRING_TYPE,
                                                64L,
                                                true,
                                                null,
                                                null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        MultiTableManager manager = new MultiTableManager(new CatalogTable[] {table});
        // Ship the transform and real row converters together before attaching task-local
        // resources.
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                SerializationUtils.clone(
                        new TransformExecuteProcessor.TransformMapPartitionsFunction(
                                transform, manager, manager));
        function.initialize(task);
        for (String key : new String[] {"east", "west"}) {
            GenericRow input = manager.convert(new SeaTunnelRow(new Object[] {key}));
            GenericRow output = (GenericRow) function.call(input).next();
            Assertions.assertEquals(
                    "east".equals(key) ? "alpha" : "beta", manager.reconvert(output).getField(0));
        }
        verify(task).addTaskCompletionListener(listener.capture());
        listener.getValue().onTaskCompletion(task);
    }

    @Test
    void opensOnceAndClosesOnceOnTaskCompletion() {
        LifecycleTracker tracker = new LifecycleTracker();
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                createFunction(new TrackingMapTransform(tracker));
        TaskContext taskContext = mock(TaskContext.class);
        ArgumentCaptor<TaskCompletionListener> listener = registerCompletionListener(taskContext);

        function.initialize(taskContext);
        function.initialize(taskContext);

        Assertions.assertEquals(1, tracker.openCount);
        verify(taskContext, times(1)).addTaskCompletionListener(listener.capture());

        listener.getValue().onTaskCompletion(taskContext);
        listener.getValue().onTaskCompletion(taskContext);
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void completionListenerSuppressesCloseFailure() {
        LifecycleTracker tracker = new LifecycleTracker();
        tracker.failOnClose = true;
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                createFunction(new TrackingMapTransform(tracker));
        TaskContext taskContext = mock(TaskContext.class);
        ArgumentCaptor<TaskCompletionListener> listener = registerCompletionListener(taskContext);

        function.initialize(taskContext);
        verify(taskContext).addTaskCompletionListener(listener.capture());

        Assertions.assertDoesNotThrow(() -> listener.getValue().onTaskCompletion(taskContext));
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void registersCleanupBeforeOpeningTransform() {
        LifecycleTracker tracker = new LifecycleTracker();
        tracker.failOnOpen = true;
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                createFunction(new TrackingMapTransform(tracker));
        TaskContext taskContext = mock(TaskContext.class);
        ArgumentCaptor<TaskCompletionListener> listener = registerCompletionListener(taskContext);

        Assertions.assertThrows(RuntimeException.class, () -> function.initialize(taskContext));
        verify(taskContext).addTaskCompletionListener(listener.capture());

        listener.getValue().onTaskCompletion(taskContext);
        Assertions.assertEquals(1, tracker.openCount);
        Assertions.assertEquals(1, tracker.closeCount);
    }

    private static TransformExecuteProcessor.TransformMapPartitionsFunction createFunction(
            SeaTunnelMapTransform<SeaTunnelRow> transform) {
        return new TransformExecuteProcessor.TransformMapPartitionsFunction(transform, null, null);
    }

    private static ArgumentCaptor<TaskCompletionListener> registerCompletionListener(
            TaskContext taskContext) {
        ArgumentCaptor<TaskCompletionListener> listener =
                ArgumentCaptor.forClass(TaskCompletionListener.class);
        doReturn(taskContext).when(taskContext).addTaskCompletionListener(listener.capture());
        return listener;
    }

    private static class LifecycleTracker implements Serializable {
        private int openCount;
        private int closeCount;
        private boolean failOnOpen;
        private boolean failOnClose;
    }

    private static class TrackingMapTransform implements SeaTunnelMapTransform<SeaTunnelRow> {
        private final LifecycleTracker tracker;

        private TrackingMapTransform(LifecycleTracker tracker) {
            this.tracker = tracker;
        }

        @Override
        public String getPluginName() {
            return "lifecycle-test";
        }

        @Override
        public void open() {
            tracker.openCount++;
            if (tracker.failOnOpen) {
                throw new RuntimeException("expected open failure");
            }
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

        @Override
        public CatalogTable getProducedCatalogTable() {
            return null;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.emptyList();
        }

        @Override
        public void close() {
            tracker.closeCount++;
            if (tracker.failOnClose) {
                throw new RuntimeException("expected close failure");
            }
        }
    }
}
