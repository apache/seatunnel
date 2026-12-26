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

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.PluginIdentifier;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.factory.TableTransformFactory;
import org.apache.seatunnel.api.table.factory.TableTransformFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.common.constants.EngineType;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.core.starter.exception.TaskExecuteException;
import org.apache.seatunnel.plugin.discovery.seatunnel.SeaTunnelFactoryDiscovery;
import org.apache.seatunnel.plugin.discovery.seatunnel.SeaTunnelTransformPluginDiscovery;
import org.apache.seatunnel.translation.spark.execution.DatasetTableInfo;
import org.apache.seatunnel.translation.spark.execution.MultiTableManager;

import org.apache.commons.collections.CollectionUtils;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRow;
import org.apache.spark.util.TaskCompletionListener;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.options.ConnectorCommonOptions.PLUGIN_NAME;
import static org.apache.seatunnel.api.options.ConnectorCommonOptions.PLUGIN_OUTPUT;

@Slf4j
public class TransformExecuteProcessor
        extends SparkAbstractPluginExecuteProcessor<TableTransformFactory> {

    protected TransformExecuteProcessor(
            SparkRuntimeEnvironment sparkRuntimeEnvironment,
            JobContext jobContext,
            List<? extends Config> pluginConfigs) {
        super(sparkRuntimeEnvironment, jobContext, pluginConfigs);
    }

    @Override
    protected List<TableTransformFactory> initializePlugins(List<? extends Config> pluginConfigs) {

        SeaTunnelTransformPluginDiscovery transformPluginDiscovery =
                new SeaTunnelTransformPluginDiscovery();

        SeaTunnelFactoryDiscovery factoryDiscovery =
                new SeaTunnelFactoryDiscovery(TableTransformFactory.class);

        List<URL> pluginJars = new ArrayList<>();
        List<TableTransformFactory> transforms =
                pluginConfigs.stream()
                        .map(
                                transformConfig -> {
                                    pluginJars.addAll(
                                            transformPluginDiscovery.getPluginJarPaths(
                                                    Lists.newArrayList(
                                                            PluginIdentifier.of(
                                                                    EngineType.SEATUNNEL
                                                                            .getEngine(),
                                                                    PluginType.TRANSFORM.getType(),
                                                                    transformConfig.getString(
                                                                            PLUGIN_NAME.key())))));
                                    return Optional.of(
                                            (TableTransformFactory)
                                                    factoryDiscovery.createPluginInstance(
                                                            PluginIdentifier.of(
                                                                    EngineType.SEATUNNEL
                                                                            .getEngine(),
                                                                    PluginType.TRANSFORM.getType(),
                                                                    transformConfig.getString(
                                                                            PLUGIN_NAME.key()))));
                                })
                        .distinct()
                        .map(Optional::get)
                        .collect(Collectors.toList());
        sparkRuntimeEnvironment.registerPlugin(pluginJars);
        return transforms;
    }

    @Override
    public List<DatasetTableInfo> execute(List<DatasetTableInfo> upstreamDataStreams)
            throws TaskExecuteException {
        if (plugins.isEmpty()) {
            return upstreamDataStreams;
        }
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        DatasetTableInfo input = upstreamDataStreams.get(0);

        Map<String, DatasetTableInfo> outputTables =
                upstreamDataStreams.stream()
                        .collect(
                                Collectors.toMap(
                                        DatasetTableInfo::getTableName,
                                        e -> e,
                                        (a, b) -> b,
                                        LinkedHashMap::new));
        for (int i = 0; i < plugins.size(); i++) {
            try {
                Config pluginConfig = pluginConfigs.get(i);
                DatasetTableInfo dataset =
                        fromSourceTable(
                                        pluginConfig,
                                        sparkRuntimeEnvironment,
                                        new ArrayList<>(outputTables.values()))
                                .orElse(input);
                TableTransformFactory factory = plugins.get(i);
                TableTransformFactoryContext context =
                        new TableTransformFactoryContext(
                                dataset.getCatalogTables(),
                                ReadonlyConfig.fromConfig(pluginConfig),
                                classLoader);
                ConfigValidator.of(context.getOptions()).validate(factory.optionRule());
                SeaTunnelTransform transform = factory.createTransform(context).createTransform();

                Dataset<Row> inputDataset = sparkTransform(transform, dataset);
                registerInputTempView(pluginConfig, inputDataset);
                String pluginOutputIdentifier =
                        ReadonlyConfig.fromConfig(pluginConfig).get(PLUGIN_OUTPUT);
                outputTables.put(
                        pluginOutputIdentifier,
                        new DatasetTableInfo(
                                inputDataset,
                                transform.getProducedCatalogTables(),
                                pluginOutputIdentifier));
            } catch (Exception e) {
                throw new TaskExecuteException(
                        String.format(
                                "SeaTunnel transform task: %s execute error",
                                plugins.get(i).factoryIdentifier()),
                        e);
            }
        }
        return new ArrayList<>(outputTables.values());
    }

    private Dataset<Row> sparkTransform(SeaTunnelTransform transform, DatasetTableInfo tableInfo) {
        MultiTableManager inputManager =
                new MultiTableManager(tableInfo.getCatalogTables().toArray(new CatalogTable[0]));
        MultiTableManager outputManager =
                new MultiTableManager(
                        (CatalogTable[])
                                transform.getProducedCatalogTables().toArray(new CatalogTable[0]));
        Dataset<Row> stream = tableInfo.getDataset();
        Encoder<Row> encoder = SparkRowEncoder.create(outputManager.getTableSchema());
        // mapPartitions rather than flatMap: the end of a partition is where rows a transform holds
        // back are flushed, see SeaTunnelFlatMapTransform#flush().
        return stream.mapPartitions(
                        new TransformMapPartitionsFunction(transform, inputManager, outputManager),
                        encoder)
                .filter(Objects::nonNull);
    }

    /**
     * Applies a transform and connects its lifecycle to the owning Spark task.
     *
     * <p>Spark invokes {@link #call(Iterator)} and the returned iterator on the task thread, so the
     * open and listener-registration flags do not require synchronization. The atomic close guard
     * tolerates repeated or concurrent task-completion callbacks.
     */
    static class TransformMapPartitionsFunction implements MapPartitionsFunction<Row, Row> {
        private final SeaTunnelTransform<SeaTunnelRow> transform;
        private final MultiTableManager inputManager;
        private final MultiTableManager outputManager;
        private final AtomicBoolean closed = new AtomicBoolean();
        private transient boolean completionListenerRegistered;
        private transient boolean opened;

        public TransformMapPartitionsFunction(
                SeaTunnelTransform<SeaTunnelRow> transform,
                MultiTableManager inputManager,
                MultiTableManager outputManager) {
            this.transform = transform;
            this.inputManager = inputManager;
            this.outputManager = outputManager;
        }

        @Override
        public Iterator<Row> call(Iterator<Row> input) {
            if (!opened) {
                initialize(TaskContext.get());
            }
            return new Iterator<Row>() {
                // Only this partition's iterator owns ready output and its single end flush.
                private final Deque<Row> ready = new ArrayDeque<>();
                private boolean flushed;

                @Override
                public boolean hasNext() {
                    while (ready.isEmpty()) {
                        if (input.hasNext()) {
                            transformRow(input.next(), ready);
                        } else if (!flushed) {
                            // The partition is exhausted: release the rows the transform held back.
                            flushed = true;
                            if (transform instanceof SeaTunnelFlatMapTransform) {
                                collect(
                                        ((SeaTunnelFlatMapTransform<SeaTunnelRow>) transform)
                                                .flush(),
                                        ready);
                            }
                        } else {
                            return false;
                        }
                    }
                    return true;
                }

                @Override
                public Row next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    return ready.poll();
                }
            };
        }

        /** Converts one input and queues only the rows the transform has released so far. */
        private void transformRow(Row row, Deque<Row> ready) {
            SeaTunnelRow seaTunnelRow;
            try {
                seaTunnelRow = inputManager.reconvert((GenericRow) row);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (transform instanceof SeaTunnelFlatMapTransform) {
                collect(
                        ((SeaTunnelFlatMapTransform<SeaTunnelRow>) transform).flatMap(seaTunnelRow),
                        ready);
            } else if (transform instanceof SeaTunnelMapTransform) {
                SeaTunnelRow seaTunnelRowTransform =
                        ((SeaTunnelMapTransform<SeaTunnelRow>) transform).map(seaTunnelRow);
                if (seaTunnelRowTransform != null) {
                    ready.add(convert(seaTunnelRowTransform));
                }
            }
        }

        /** Preserves release order when a batch produces more than one Spark row. */
        private void collect(List<SeaTunnelRow> seaTunnelRows, Deque<Row> ready) {
            if (CollectionUtils.isNotEmpty(seaTunnelRows)) {
                for (SeaTunnelRow seaTunnelRowTransform : seaTunnelRows) {
                    ready.add(convert(seaTunnelRowTransform));
                }
            }
        }

        /** Re-encodes each released row using its own table and the produced schema. */
        private Row convert(SeaTunnelRow seaTunnelRow) {
            try {
                return outputManager.convert(seaTunnelRow);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /**
         * Opens the transform once for this task.
         *
         * <p>The completion listener must be registered before {@link SeaTunnelTransform#open()} so
         * resources created by a partially failed open attempt are still released.
         */
        void initialize(TaskContext taskContext) {
            if (opened) {
                return;
            }
            Objects.requireNonNull(taskContext, "Spark TaskContext must be available");
            if (!completionListenerRegistered) {
                taskContext.addTaskCompletionListener(
                        (TaskCompletionListener) context -> closeTransform());
                completionListenerRegistered = true;
            }
            transform.open();
            opened = true;
        }

        /** Closes the transform at most once without changing the task's existing outcome. */
        private void closeTransform() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            try {
                transform.close();
            } catch (RuntimeException e) {
                log.warn("Failed to close SeaTunnel transform {}", transform.getPluginName(), e);
            }
        }
    }
}
