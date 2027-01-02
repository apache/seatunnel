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

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.PluginIdentifier;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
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
import org.apache.seatunnel.translation.flink.schema.SchemaEvolutionControlMessage;

import org.apache.commons.collections.CollectionUtils;
import org.apache.flink.api.common.functions.AbstractRichFunction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.util.Collector;

import lombok.extern.slf4j.Slf4j;

import java.net.URL;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.options.ConnectorCommonOptions.PLUGIN_NAME;
import static org.apache.seatunnel.api.options.ConnectorCommonOptions.PLUGIN_OUTPUT;

@SuppressWarnings("unchecked,rawtypes")
@Slf4j
public class TransformExecuteProcessor
        extends FlinkAbstractPluginExecuteProcessor<TableTransformFactory> {

    protected TransformExecuteProcessor(
            List<URL> jarPaths,
            Config envConfig,
            List<? extends Config> pluginConfigs,
            JobContext jobContext) {
        super(jarPaths, envConfig, pluginConfigs, jobContext);
    }

    @Override
    protected List<TableTransformFactory> initializePlugins(
            List<URL> jarPaths, List<? extends Config> pluginConfigs) {
        SeaTunnelTransformPluginDiscovery transformPluginDiscovery =
                new SeaTunnelTransformPluginDiscovery();
        SeaTunnelFactoryDiscovery factoryDiscovery =
                new SeaTunnelFactoryDiscovery(TableTransformFactory.class, ADD_URL_TO_CLASSLOADER);
        return pluginConfigs.stream()
                .map(
                        transformConfig -> {
                            jarPaths.addAll(
                                    transformPluginDiscovery.getPluginJarPaths(
                                            Lists.newArrayList(
                                                    PluginIdentifier.of(
                                                            EngineType.SEATUNNEL.getEngine(),
                                                            PluginType.TRANSFORM.getType(),
                                                            transformConfig.getString(
                                                                    PLUGIN_NAME.key())))));
                            return Optional.of(
                                    (TableTransformFactory)
                                            factoryDiscovery.createPluginInstance(
                                                    PluginIdentifier.of(
                                                            EngineType.SEATUNNEL.getEngine(),
                                                            PluginType.TRANSFORM.getType(),
                                                            transformConfig.getString(
                                                                    PLUGIN_NAME.key()))));
                        })
                .distinct()
                .map(Optional::get)
                .collect(Collectors.toList());
    }

    @Override
    public List<DataStreamTableInfo> execute(List<DataStreamTableInfo> upstreamDataStreams)
            throws TaskExecuteException {
        if (plugins.isEmpty()) {
            return upstreamDataStreams;
        }
        DataStreamTableInfo input = upstreamDataStreams.get(0);
        Map<String, DataStreamTableInfo> outputTables =
                upstreamDataStreams.stream()
                        .collect(
                                Collectors.toMap(
                                        DataStreamTableInfo::getTableName,
                                        e -> e,
                                        (a, b) -> b,
                                        LinkedHashMap::new));

        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        for (int i = 0; i < plugins.size(); i++) {
            try {
                Config pluginConfig = pluginConfigs.get(i);
                DataStreamTableInfo stream =
                        fromSourceTable(pluginConfig, new ArrayList<>(outputTables.values()))
                                .orElse(input);
                TableTransformFactory factory = plugins.get(i);
                TableTransformFactoryContext context =
                        new TableTransformFactoryContext(
                                stream.getCatalogTables(),
                                ReadonlyConfig.fromConfig(pluginConfig),
                                classLoader);
                ConfigValidator.of(context.getOptions()).validate(factory.optionRule());
                SeaTunnelTransform transform = factory.createTransform(context).createTransform();

                transform.setJobContext(jobContext);
                DataStream<SeaTunnelRow> inputStream =
                        flinkTransform(
                                transform,
                                stream.getDataStream(),
                                stream.isSchemaEvolutionEnabled());
                String pluginOutputIdentifier =
                        ReadonlyConfig.fromConfig(pluginConfig).get(PLUGIN_OUTPUT);
                // TODO transform support multi tables
                outputTables.put(
                        pluginOutputIdentifier,
                        new DataStreamTableInfo(
                                inputStream,
                                transform.getProducedCatalogTables(),
                                pluginOutputIdentifier,
                                stream.isSchemaEvolutionEnabled()));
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

    protected DataStream<SeaTunnelRow> flinkTransform(
            SeaTunnelTransform transform, DataStream<SeaTunnelRow> stream) {
        return flinkTransform(transform, stream, false);
    }

    protected DataStream<SeaTunnelRow> flinkTransform(
            SeaTunnelTransform transform,
            DataStream<SeaTunnelRow> stream,
            boolean preserveUpstreamParallelism) {
        int upstreamParallelism = stream.getParallelism();
        boolean alignParallelism = preserveUpstreamParallelism && upstreamParallelism > 0;
        if (transform instanceof SeaTunnelFlatMapTransform) {
            // An operator rather than DataStream#flatMap: it flushes rows the transform holds back
            // before a checkpoint barrier and at the end of a bounded input.
            SingleOutputStreamOperator<SeaTunnelRow> flatMapped =
                    stream.transform(
                            String.format("%s-Transform", transform.getPluginName()),
                            TypeInformation.of(SeaTunnelRow.class),
                            new TransformFlatMapOperator(
                                    flinkRuntimeEnvironment
                                            .getStreamExecutionEnvironment()
                                            .clean(new ArrayFlatMap(transform))));
            if (alignParallelism) {
                flatMapped.setParallelism(upstreamParallelism);
            }
            return flatMapped;
        }

        SingleOutputStreamOperator<SeaTunnelRow> mapped =
                stream.transform(
                        String.format("%s-Transform", transform.getPluginName()),
                        TypeInformation.of(SeaTunnelRow.class),
                        new StreamMap<>(
                                flinkRuntimeEnvironment
                                        .getStreamExecutionEnvironment()
                                        .clean(new TransformMapFunction(transform))));
        if (alignParallelism) {
            mapped.setParallelism(upstreamParallelism);
        }
        // null value shouldn't be passed to downstream
        SingleOutputStreamOperator<SeaTunnelRow> filtered = mapped.filter(Objects::nonNull);
        if (alignParallelism) {
            filtered.setParallelism(upstreamParallelism);
        }
        return filtered;
    }

    /**
     * Bridges Flink's rich-function lifecycle to a {@link SeaTunnelTransform} instance.
     *
     * <p>Opening and record processing run on the operator task thread, so {@code opened} does not
     * require synchronization. The atomic close guard also makes cleanup safe when Flink invokes
     * more than one cleanup path.
     */
    private abstract static class LifecycleAwareTransformFunction extends AbstractRichFunction {

        protected final SeaTunnelTransform<SeaTunnelRow> transform;
        private final AtomicBoolean closed = new AtomicBoolean();
        private transient boolean opened;

        private LifecycleAwareTransformFunction(SeaTunnelTransform<SeaTunnelRow> transform) {
            this.transform = transform;
        }

        @Override
        public void open(Configuration parameters) {
            if (!opened) {
                transform.open();
                opened = true;
            }
        }

        @Override
        public void close() {
            // Close at most once and never let a cleanup failure mask the task's original outcome.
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

    static SeaTunnelRow mapRow(SeaTunnelTransform transform, SeaTunnelRow row) {
        if (SchemaEvolutionControlMessage.isSchemaBroadcast(row)) {
            if (SchemaEvolutionControlMessage.isFilteredSchemaChange(row)) {
                return row;
            }
            return SchemaEvolutionControlMessage.transformedSchemaChangeRow(
                    row,
                    transform.mapSchemaChangeEvent(
                            SchemaEvolutionControlMessage.schemaChangeEvent(row)));
        }

        SeaTunnelRow mappedRow = ((SeaTunnelMapTransform<SeaTunnelRow>) transform).map(row);
        SchemaEvolutionControlMessage.copyRequiredSchemaChange(row, mappedRow);
        return mappedRow;
    }

    /** Lifecycle-aware adapter for map transforms. */
    static class TransformMapFunction extends LifecycleAwareTransformFunction
            implements MapFunction<SeaTunnelRow, SeaTunnelRow> {

        TransformMapFunction(SeaTunnelTransform<SeaTunnelRow> transform) {
            super(transform);
        }

        @Override
        public SeaTunnelRow map(SeaTunnelRow row) {
            return mapRow(transform, row);
        }
    }

    /** Lifecycle-aware adapter for flat-map transforms. */
    static class ArrayFlatMap extends LifecycleAwareTransformFunction
            implements FlatMapFunction<SeaTunnelRow, SeaTunnelRow> {

        ArrayFlatMap(SeaTunnelTransform<SeaTunnelRow> transform) {
            super(transform);
        }

        @Override
        public void flatMap(SeaTunnelRow row, Collector<SeaTunnelRow> collector) {
            if (SchemaEvolutionControlMessage.isSchemaBroadcast(row)) {
                // Held rows carry the schema from before the change, so they leave first.
                flush(collector);
                if (SchemaEvolutionControlMessage.isFilteredSchemaChange(row)) {
                    collector.collect(row);
                } else {
                    collector.collect(
                            SchemaEvolutionControlMessage.transformedSchemaChangeRow(
                                    row,
                                    transform.mapSchemaChangeEvent(
                                            SchemaEvolutionControlMessage.schemaChangeEvent(row))));
                }
                return;
            }

            List<SeaTunnelRow> rows =
                    ((SeaTunnelFlatMapTransform<SeaTunnelRow>) transform).flatMap(row);
            if (CollectionUtils.isNotEmpty(rows)) {
                for (SeaTunnelRow rowResult : rows) {
                    // A row released from an earlier input keeps its own schema dependency.
                    if (SchemaEvolutionControlMessage.requiredSchemaChangeId(rowResult) == null) {
                        SchemaEvolutionControlMessage.copyRequiredSchemaChange(row, rowResult);
                    }
                    collector.collect(rowResult);
                }
            }
        }

        /**
         * Emits the rows the transform holds back, see {@link SeaTunnelFlatMapTransform#flush()}.
         */
        void flush(Collector<SeaTunnelRow> collector) {
            List<SeaTunnelRow> rows = ((SeaTunnelFlatMapTransform<SeaTunnelRow>) transform).flush();
            if (CollectionUtils.isNotEmpty(rows)) {
                for (SeaTunnelRow rowResult : rows) {
                    collector.collect(rowResult);
                }
            }
        }
    }
}
