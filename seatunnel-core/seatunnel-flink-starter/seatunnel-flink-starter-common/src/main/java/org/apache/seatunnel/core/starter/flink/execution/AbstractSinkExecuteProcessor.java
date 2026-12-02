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
import org.apache.seatunnel.api.common.multitable.MultiTableFailedTable;
import org.apache.seatunnel.api.common.multitable.MultiTableFailureHelper;
import org.apache.seatunnel.api.common.multitable.MultiTableFailurePhase;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.sink.DirtyCollectorConfigProcessor;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.NoOpDirtyRecordCollector;
import org.apache.seatunnel.api.sink.SaveModeExecuteWrapper;
import org.apache.seatunnel.api.sink.SaveModeHandler;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SupportMultiTableSink;
import org.apache.seatunnel.api.sink.SupportSaveMode;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.FactoryUtil;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.EngineType;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.core.starter.exception.TaskExecuteException;
import org.apache.seatunnel.plugin.discovery.seatunnel.SeaTunnelFactoryDiscovery;
import org.apache.seatunnel.plugin.discovery.seatunnel.SeaTunnelSinkPluginDiscovery;

import org.apache.flink.streaming.api.datastream.DataStreamSink;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode.HANDLE_SAVE_MODE_FAILED;
import static org.apache.seatunnel.api.options.ConnectorCommonOptions.PLUGIN_NAME;
import static org.apache.seatunnel.api.table.factory.FactoryUtil.discoverOptionalFactory;

/** Abstract base class for Sink execute processors. */
public abstract class AbstractSinkExecuteProcessor
        extends FlinkAbstractPluginExecuteProcessor<Optional<? extends Factory>> {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(AbstractSinkExecuteProcessor.class);

    protected AbstractSinkExecuteProcessor(
            List<URL> jarPaths,
            Config envConfig,
            List<? extends Config> pluginConfigs,
            JobContext jobContext) {
        super(jarPaths, envConfig, pluginConfigs, jobContext);
    }

    @Override
    protected List<Optional<? extends Factory>> initializePlugins(
            List<URL> jarPaths, List<? extends Config> pluginConfigs) {

        SeaTunnelFactoryDiscovery factoryDiscovery =
                new SeaTunnelFactoryDiscovery(TableSinkFactory.class, ADD_URL_TO_CLASSLOADER);
        SeaTunnelSinkPluginDiscovery sinkPluginDiscovery =
                new SeaTunnelSinkPluginDiscovery(ADD_URL_TO_CLASSLOADER);
        Function<String, TableSinkFactory> discoverOptionalFactoryFunction =
                pluginName ->
                        (TableSinkFactory)
                                factoryDiscovery
                                        .createOptionalPluginInstance(
                                                PluginIdentifier.of(
                                                        EngineType.SEATUNNEL.getEngine(),
                                                        PluginType.SINK.getType(),
                                                        pluginName))
                                        .orElse(null);

        return pluginConfigs.stream()
                .map(
                        sinkConfig -> {
                            // Add jar paths for each plugin
                            jarPaths.addAll(
                                    sinkPluginDiscovery.getPluginJarPaths(
                                            Lists.newArrayList(
                                                    PluginIdentifier.of(
                                                            EngineType.SEATUNNEL.getEngine(),
                                                            PluginType.SINK.getType(),
                                                            sinkConfig.getString(
                                                                    PLUGIN_NAME.key())))));
                            ClassLoader classLoader =
                                    Thread.currentThread().getContextClassLoader();
                            return discoverOptionalFactory(
                                    classLoader,
                                    TableSinkFactory.class,
                                    sinkConfig.getString(PLUGIN_NAME.key()),
                                    discoverOptionalFactoryFunction);
                        })
                .distinct()
                .collect(Collectors.toList());
    }

    @Override
    public List<DataStreamTableInfo> execute(List<DataStreamTableInfo> upstreamDataStreams)
            throws TaskExecuteException {
        SeaTunnelSinkPluginDiscovery sinkPluginDiscovery =
                new SeaTunnelSinkPluginDiscovery(ADD_URL_TO_CLASSLOADER);
        DataStreamTableInfo input = upstreamDataStreams.get(upstreamDataStreams.size() - 1);
        Function<PluginIdentifier, SeaTunnelSink> fallbackCreateSink =
                sinkPluginDiscovery::createPluginInstance;
        List<MultiTableFailedTable> skippedTables = new ArrayList<>();
        boolean createdAnySink = false;

        for (int i = 0; i < plugins.size(); i++) {
            Optional<? extends Factory> factory = plugins.get(i);
            Config sinkConfig = pluginConfigs.get(i);
            Config mergedSinkConfig =
                    DirtyCollectorConfigProcessor.getMergedSinkConfigForDirty(
                            envConfig, sinkConfig);
            DataStreamTableInfo stream =
                    fromSourceTable(sinkConfig, upstreamDataStreams).orElse(input);
            DirtyRecordCollector dirtyCollector =
                    createDirtyRecordCollector(
                            envConfig,
                            sinkConfig,
                            stream.getCatalogTables().isEmpty()
                                    ? null
                                    : stream.getCatalogTables().get(0),
                            stream.getCatalogTables().size());
            Throwable planningFailure = null;
            try {
                Map<TablePath, SeaTunnelSink> sinks = new HashMap<>();
                List<MultiTableFailedTable> currentSkippedTables = new ArrayList<>();

                for (CatalogTable catalogTable : stream.getCatalogTables()) {
                    SeaTunnelSink sink;
                    try {
                        sink =
                                FactoryUtil.createAndPrepareSink(
                                        catalogTable,
                                        ReadonlyConfig.fromConfig(mergedSinkConfig),
                                        classLoader,
                                        sinkConfig.getString(PLUGIN_NAME.key()),
                                        fallbackCreateSink,
                                        ((TableSinkFactory) (factory.orElse(null))));
                        sink.setJobContext(jobContext);
                    } catch (Exception error) {
                        if (!shouldContinueOtherTables()) {
                            throw wrapThrowable(error);
                        }
                        logSkippedTable(
                                currentSkippedTables,
                                skippedTables,
                                catalogTable,
                                sinkConfig,
                                MultiTableFailurePhase.SINK_INIT,
                                error);
                        continue;
                    }
                    DirtyCollectorConfigProcessor.validateSinkSupport(mergedSinkConfig, sink);
                    try {
                        handleSaveMode(sink);
                        TableIdentifier tableId = catalogTable.getTableId();
                        sinks.put(tableId.toTablePath(), sink);
                    } catch (Exception error) {
                        if (!shouldContinueOtherTables()) {
                            throw wrapThrowable(error);
                        }
                        logSkippedTable(
                                currentSkippedTables,
                                skippedTables,
                                catalogTable,
                                sinkConfig,
                                MultiTableFailurePhase.SAVE_MODE,
                                error);
                    }
                }

                if (sinks.isEmpty()) {
                    continue;
                }

                SeaTunnelSink sink =
                        tryGenerateMultiTableSink(
                                sinks,
                                MultiTableFailureHelper.withFailedTables(
                                        MultiTableFailureHelper.mergeOptions(
                                                ReadonlyConfig.fromConfig(sinkConfig),
                                                ReadonlyConfig.fromConfig(envConfig)),
                                        currentSkippedTables),
                                classLoader);
                createdAnySink = true;

                boolean sinkParallelism = sinkConfig.hasPath(EnvCommonOptions.PARALLELISM.key());
                boolean envParallelism = envConfig.hasPath(EnvCommonOptions.PARALLELISM.key());
                int parallelism =
                        sinkParallelism
                                ? sinkConfig.getInt(EnvCommonOptions.PARALLELISM.key())
                                : envParallelism
                                        ? envConfig.getInt(EnvCommonOptions.PARALLELISM.key())
                                        : 1;

                DataStreamSink<SeaTunnelRow> dataStreamSink =
                        createVersionSpecificDataStreamSink(
                                stream, sink, parallelism, sinkConfig, dirtyCollector);

                if (sinkParallelism || envParallelism) {
                    dataStreamSink.setParallelism(parallelism);
                }
            } catch (Throwable failure) {
                if (failure instanceof Error) {
                    planningFailure = failure;
                    throw (Error) failure;
                }
                if (failure instanceof RuntimeException) {
                    planningFailure = failure;
                    throw (RuntimeException) failure;
                }
                if (failure instanceof TaskExecuteException) {
                    planningFailure = failure;
                    throw (TaskExecuteException) failure;
                }
                TaskExecuteException wrapped =
                        new TaskExecuteException("Execute Flink sink failed", failure);
                planningFailure = wrapped;
                throw wrapped;
            } finally {
                DirtyCollectorConfigProcessor.closeAfterPlanningFailure(
                        dirtyCollector, planningFailure);
            }
        }
        if (!createdAnySink && !skippedTables.isEmpty()) {
            throw new TaskExecuteException(
                    MultiTableFailureHelper.formatFailedTableSummary(
                            "All candidate sink tables were skipped in Flink starter.",
                            skippedTables));
        }
        if (createdAnySink && !skippedTables.isEmpty()) {
            LOGGER.warn(
                    MultiTableFailureHelper.formatFailedTableSummary(
                            "Some sink tables were skipped in Flink starter.", skippedTables));
        }
        // the sink is the last stream
        return null;
    }

    /**
     * Creates the version-specific sink through the original subclass extension hook.
     *
     * <p>Existing subclasses continue to implement this signature when dirty handling is absent.
     */
    protected abstract DataStreamSink<SeaTunnelRow> createVersionSpecificDataStreamSink(
            DataStreamTableInfo stream, SeaTunnelSink sink, int parallelism, Config sinkConfig);

    /**
     * Supplies optional dirty handling without silently ignoring it in legacy subclasses.
     *
     * <p>Version adapters that support active dirty collectors override this method explicitly.
     */
    protected DataStreamSink<SeaTunnelRow> createVersionSpecificDataStreamSink(
            DataStreamTableInfo stream,
            SeaTunnelSink sink,
            int parallelism,
            Config sinkConfig,
            DirtyRecordCollector dirtyCollector) {
        if (dirtyCollector != null && !(dirtyCollector instanceof NoOpDirtyRecordCollector)) {
            throw new UnsupportedOperationException(
                    "This Flink sink adapter does not support active dirty handling");
        }
        return createVersionSpecificDataStreamSink(stream, sink, parallelism, sinkConfig);
    }

    /**
     * Resolves the optional dirty policy for an input without explicit catalog metadata.
     *
     * <p>Explicit configuration errors propagate; only the absent configuration path may retain the
     * no-op behavior expected by older starter integrations.
     */
    protected DirtyRecordCollector createDirtyRecordCollector(Config envConfig, Config sinkConfig) {
        return createDirtyRecordCollector(envConfig, sinkConfig, null);
    }

    /**
     * Resolves a policy for one catalog table before preparing its sink.
     *
     * <p>Callers with multiple input tables must use the count-aware overload so template expansion
     * cannot share a validator initialized against the wrong schema.
     */
    protected DirtyRecordCollector createDirtyRecordCollector(
            Config envConfig, Config sinkConfig, CatalogTable catalogTable) {
        return createDirtyRecordCollector(envConfig, sinkConfig, catalogTable, 1);
    }

    /**
     * Validates the input boundary and initializes its optional dirty policy during planning.
     *
     * <p>This runs before connector preparation or save-mode effects. The caller owns cleanup until
     * the policy is transferred to the successfully constructed sink path.
     */
    protected DirtyRecordCollector createDirtyRecordCollector(
            Config envConfig, Config sinkConfig, CatalogTable catalogTable, int inputTableCount) {
        try {
            return DirtyCollectorConfigProcessor.processConfig(
                    envConfig, sinkConfig, catalogTable, inputTableCount);
        } catch (Exception e) {
            if (DirtyCollectorConfigProcessor.hasDirtyHandlingConfig(envConfig, sinkConfig)) {
                throw e;
            }
            LOGGER.warn("Failed to create dirty record collector, using NoOp collector", e);
            return NoOpDirtyRecordCollector.INSTANCE;
        }
    }

    // if not support multi table, rollback
    public SeaTunnelSink tryGenerateMultiTableSink(
            Map<TablePath, SeaTunnelSink> sinks,
            ReadonlyConfig sinkConfig,
            ClassLoader classLoader) {
        if (sinks.isEmpty()) {
            return null;
        }
        if (sinks.values().stream().anyMatch(sink -> !(sink instanceof SupportMultiTableSink))) {
            LOGGER.info("Unsupported multi table sink api, rollback to sink template");
            // choose the first sink
            return sinks.values().iterator().next();
        }
        return FactoryUtil.createMultiTableSink(sinks, sinkConfig, classLoader);
    }

    public void handleSaveMode(SeaTunnelSink seaTunnelSink) {
        if (seaTunnelSink instanceof SupportSaveMode) {
            SupportSaveMode saveModeSink = (SupportSaveMode) seaTunnelSink;
            Optional<SaveModeHandler> saveModeHandler = saveModeSink.getSaveModeHandler();
            if (saveModeHandler.isPresent()) {
                try (SaveModeHandler handler = saveModeHandler.get()) {
                    handler.open();
                    new SaveModeExecuteWrapper(handler).execute();
                } catch (Exception e) {
                    throw new SeaTunnelRuntimeException(HANDLE_SAVE_MODE_FAILED, e);
                }
            }
        }
    }

    protected boolean shouldContinueOtherTables() {
        return MultiTableFailureHelper.shouldContinueOtherTables(
                ReadonlyConfig.fromConfig(envConfig));
    }

    protected RuntimeException wrapThrowable(Throwable error) {
        if (error instanceof RuntimeException) {
            return (RuntimeException) error;
        }
        return new RuntimeException(error);
    }

    private void logSkippedTable(
            List<MultiTableFailedTable> currentSkippedTables,
            List<MultiTableFailedTable> skippedTables,
            CatalogTable catalogTable,
            Config sinkConfig,
            MultiTableFailurePhase phase,
            Throwable error) {
        MultiTableFailedTable failedTable =
                MultiTableFailureHelper.buildFailedTable(
                        catalogTable.getTablePath().getFullName(),
                        phase,
                        sinkConfig.getString(PLUGIN_NAME.key()),
                        error);
        currentSkippedTables.add(failedTable);
        skippedTables.add(failedTable);
        LOGGER.warn(
                "Skip failed sink table in Flink starter: {}",
                MultiTableFailureHelper.formatFailedTableLine(failedTable),
                error);
    }
}
