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
import org.apache.seatunnel.shade.com.typesafe.config.ConfigUtil;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValueFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.Constants;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.TypesafeConfigUtils;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.core.starter.exception.TaskExecuteException;
import org.apache.seatunnel.core.starter.execution.PluginExecuteProcessor;
import org.apache.seatunnel.core.starter.execution.RuntimeEnvironment;
import org.apache.seatunnel.core.starter.execution.TaskExecution;
import org.apache.seatunnel.core.starter.flink.FlinkStarter;
import org.apache.seatunnel.lineage.LineageConfig;
import org.apache.seatunnel.lineage.LineageDataset;
import org.apache.seatunnel.lineage.LineageDatasetFactory;
import org.apache.seatunnel.translation.flink.metric.FlinkJobMetricsSummary;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.streaming.api.graph.StreamGraph;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Used to execute a SeaTunnelTask. */
public class FlinkExecution implements TaskExecution {

    static {
        // Load DriverManager first to avoid deadlock between DriverManager's
        // static initialization block and specific driver class's static
        // initialization block when two different driver classes are loading
        // concurrently using Class.forName while DriverManager is uninitialized
        // before.
        //
        // This could happen in JDK 8 but not above as driver loading has been
        // moved out of DriverManager's static initialization block since JDK 9.
        DriverManager.getDrivers();
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(FlinkExecution.class);

    private final FlinkRuntimeEnvironment flinkRuntimeEnvironment;
    private final PluginExecuteProcessor<DataStreamTableInfo, FlinkRuntimeEnvironment>
            sourcePluginExecuteProcessor;
    private final PluginExecuteProcessor<DataStreamTableInfo, FlinkRuntimeEnvironment>
            transformPluginExecuteProcessor;
    private final PluginExecuteProcessor<DataStreamTableInfo, FlinkRuntimeEnvironment>
            sinkPluginExecuteProcessor;
    private final List<URL> jarPaths;
    private final JobContext jobContext;
    private final LineageConfig lineageConfig;
    private final List<LineageDataset> lineageInputs;
    private final List<LineageDataset> lineageOutputs;
    private final boolean lineageStatisticsAttributable;

    public FlinkExecution(Config config) {
        try {
            jarPaths =
                    new ArrayList<>(
                            Collections.singletonList(
                                    new File(
                                                    Common.appStarterDir()
                                                            .resolve(FlinkStarter.APP_JAR_NAME)
                                                            .toString())
                                            .toURI()
                                            .toURL()));
        } catch (MalformedURLException e) {
            throw new SeaTunnelException("load flink starter error.", e);
        }
        Config envConfig = config.getConfig("env");
        Map<String, Object> envOptions = ReadonlyConfig.fromConfig(envConfig).getSourceMap();
        LineageConfig.rejectJobAuthToken(envOptions);
        LineageConfig resolvedLineageConfig = LineageConfig.defaults();
        List<LineageDataset> resolvedLineageInputs = Collections.emptyList();
        List<LineageDataset> resolvedLineageOutputs = Collections.emptyList();
        boolean resolvedStatisticsAttributable = false;
        if (!FlinkLineageSupport.isSupported()) {
            // 1.13 and 1.15 never report lineage. Read only the enabled flag for the warning, and
            // do not resolve timeout, retry, URL or transport: an illegal value must not fail a
            // job those starters cannot annotate.
            FlinkLineageSupport.warnIfEnabledButUnsupported(envOptions);
        } else {
            LineageConfig candidateLineageConfig = FlinkLineageSupport.resolveConfig(envOptions);
            if (candidateLineageConfig.enabled()) {
                resolvedLineageConfig = candidateLineageConfig;
                resolvedLineageInputs =
                        collectLineageDatasets(
                                config.getConfigList(Constants.SOURCE), Constants.SOURCE);
                SinkLineage collectedSinks =
                        collectSinkLineage(config.getConfigList(Constants.SINK));
                resolvedLineageOutputs = collectedSinks.datasets;
                resolvedStatisticsAttributable = collectedSinks.statisticsAttributable;
            }
        }
        this.lineageConfig = resolvedLineageConfig;
        this.lineageInputs = resolvedLineageInputs;
        this.lineageOutputs = resolvedLineageOutputs;
        this.lineageStatisticsAttributable = resolvedStatisticsAttributable;
        registerPlugin(envConfig);
        JobContext jobContext = new JobContext();
        jobContext.setJobMode(RuntimeEnvironment.getJobMode(config));
        jobContext.setEnableCheckpoint(RuntimeEnvironment.getEnableCheckpoint(config));
        this.jobContext = jobContext;

        this.sourcePluginExecuteProcessor =
                new SourceExecuteProcessor(
                        jarPaths, envConfig, config.getConfigList(Constants.SOURCE), jobContext);
        this.transformPluginExecuteProcessor =
                new TransformExecuteProcessor(
                        jarPaths,
                        envConfig,
                        TypesafeConfigUtils.getConfigList(
                                config, Constants.TRANSFORM, Collections.emptyList()),
                        jobContext);
        this.sinkPluginExecuteProcessor =
                new SinkExecuteProcessor(
                        jarPaths, envConfig, config.getConfigList(Constants.SINK), jobContext);

        this.flinkRuntimeEnvironment =
                FlinkRuntimeEnvironment.getInstance(
                        this.registerPlugin(config, new HashSet<>(jarPaths)));

        this.sourcePluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
        this.transformPluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
        this.sinkPluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
    }

    @Override
    public void execute() throws TaskExecuteException {
        List<DataStreamTableInfo> dataStreams = new ArrayList<>();
        dataStreams = sourcePluginExecuteProcessor.execute(dataStreams);
        dataStreams = transformPluginExecuteProcessor.execute(dataStreams);
        sinkPluginExecuteProcessor.execute(dataStreams);
        LOGGER.info(
                "Flink Execution Plan: {}",
                flinkRuntimeEnvironment.getStreamExecutionEnvironment().getExecutionPlan());
        LOGGER.info("Flink job name: {}", flinkRuntimeEnvironment.getJobName());
        if (flinkRuntimeEnvironment.getJobMode() == JobMode.BATCH) {
            OptionalLong checkpointInterval =
                    flinkRuntimeEnvironment.resolveCheckpointInterval(false);
            boolean enableCheckpointForBatch =
                    checkpointInterval.isPresent() && checkpointInterval.getAsLong() > 0;
            if (!enableCheckpointForBatch) {
                flinkRuntimeEnvironment
                        .getStreamExecutionEnvironment()
                        .setRuntimeMode(RuntimeExecutionMode.BATCH);
                LOGGER.info("Flink job Mode: {}", JobMode.BATCH);
            }
        }
        StreamGraph lineageStreamGraph = null;
        try {
            final long jobStartTime = System.currentTimeMillis();
            lineageStreamGraph =
                    lineageConfig.enabled()
                            ? FlinkLineageSupport.register(
                                    flinkRuntimeEnvironment.getStreamExecutionEnvironment(),
                                    lineageConfig,
                                    jobContext,
                                    lineageInputs,
                                    lineageOutputs,
                                    flinkRuntimeEnvironment.getJobName(),
                                    lineageStatisticsAttributable)
                            : null;
            JobExecutionResult jobResult =
                    lineageStreamGraph == null
                            ? flinkRuntimeEnvironment
                                    .getStreamExecutionEnvironment()
                                    .execute(flinkRuntimeEnvironment.getJobName())
                            : flinkRuntimeEnvironment
                                    .getStreamExecutionEnvironment()
                                    .execute(lineageStreamGraph);
            final long jobEndTime = System.currentTimeMillis();

            final FlinkJobMetricsSummary jobMetricsSummary =
                    FlinkJobMetricsSummary.builder()
                            .jobExecutionResult(jobResult)
                            .jobStartTime(jobStartTime)
                            .jobEndTime(jobEndTime)
                            .build();

            LOGGER.info("Job finished, execution result: \n{}", jobMetricsSummary);
        } catch (Exception e) {
            if (lineageStreamGraph != null) {
                // A synchronous executor rejection never reaches onJobSubmitted, so the listener
                // cannot close the START events register() already sent. After acceptance the
                // JobManager hook owns the terminal event, and a failed future has already been
                // closed by the listener; the handle emits FAIL only when neither happened.
                FlinkLineageSupport.closeUnsubmittedRuns();
            }
            String lineageDeploymentHint = FlinkLineageSupport.describeMissingHookClass(e);
            if (lineageDeploymentHint != null) {
                throw new TaskExecuteException(lineageDeploymentHint, e);
            }
            throw new TaskExecuteException("Execute Flink job error", e);
        } finally {
            // After the catch path has closed an unsubmitted run. The listener keeps the
            // SubmissionState itself, so this only drops the thread-local copy.
            FlinkLineageSupport.clearCurrentSubmission();
        }
    }

    /** Extracts each connector independently so metadata failures do not prevent execution. */
    static List<LineageDataset> collectLineageDatasets(
            List<? extends Config> connectorConfigs, String connectorType) {
        List<LineageDataset> datasets = new ArrayList<>();
        int index = 0;
        for (Config config : connectorConfigs) {
            index++;
            try {
                datasets.addAll(
                        LineageDatasetFactory.fromConnectorOptions(
                                ReadonlyConfig.fromConfig(config).getSourceMap()));
            } catch (Exception | LinkageError error) {
                LOGGER.warn(
                        "Failed to extract lineage for {} connector #{}: {}",
                        connectorType,
                        index,
                        error.getClass().getName());
            }
        }
        return datasets.stream().distinct().collect(Collectors.toList());
    }

    /**
     * Collects sink datasets and decides whether job-wide write counters belong to one output.
     *
     * <p>{@code SinkWriteCount} and {@code SinkWriteBytes} are job totals. They can be copied onto
     * a lineage output only when every sink resolved to a dataset and those datasets collapse to a
     * single identity. A Console sink, a failed extractor, or a second table all contribute writes
     * that the extracted dataset list does not describe, so the totals stay unattributed.
     */
    static SinkLineage collectSinkLineage(List<? extends Config> sinkConfigs) {
        List<LineageDataset> datasets = new ArrayList<>();
        boolean everySinkResolved = sinkConfigs != null && !sinkConfigs.isEmpty();
        int index = 0;
        if (sinkConfigs != null) {
            for (Config config : sinkConfigs) {
                index++;
                try {
                    List<LineageDataset> extracted =
                            LineageDatasetFactory.fromConnectorOptions(
                                    ReadonlyConfig.fromConfig(config).getSourceMap());
                    if (extracted == null || extracted.isEmpty()) {
                        everySinkResolved = false;
                    } else {
                        datasets.addAll(extracted);
                    }
                } catch (Exception | LinkageError error) {
                    everySinkResolved = false;
                    LOGGER.warn(
                            "Failed to extract lineage for {} connector #{}: {}",
                            Constants.SINK,
                            index,
                            error.getClass().getName());
                }
            }
        }
        List<LineageDataset> distinct = datasets.stream().distinct().collect(Collectors.toList());
        return new SinkLineage(distinct, everySinkResolved && distinct.size() == 1);
    }

    /** Sink datasets plus whether job-wide counters can be attributed to one output. */
    static final class SinkLineage {
        final List<LineageDataset> datasets;
        final boolean statisticsAttributable;

        SinkLineage(List<LineageDataset> datasets, boolean statisticsAttributable) {
            this.datasets = datasets;
            this.statisticsAttributable = statisticsAttributable;
        }
    }

    private void registerPlugin(Config envConfig) {
        List<Path> thirdPartyJars = new ArrayList<>();
        if (envConfig.hasPath(EnvCommonOptions.JARS.key())) {
            thirdPartyJars =
                    new ArrayList<>(
                            Common.getThirdPartyJars(
                                    envConfig.getString(EnvCommonOptions.JARS.key())));
        }
        thirdPartyJars.addAll(Common.getPluginsJarDependenciesWithoutConnectorDependency());
        List<URL> jarDependencies =
                Stream.concat(thirdPartyJars.stream(), Common.getLibJars().stream())
                        .map(Path::toUri)
                        .map(
                                uri -> {
                                    try {
                                        return uri.toURL();
                                    } catch (MalformedURLException e) {
                                        throw new RuntimeException(
                                                "the uri of jar illegal:" + uri, e);
                                    }
                                })
                        .collect(Collectors.toList());
        FlinkAbstractPluginExecuteProcessor.ADD_URL_TO_CLASSLOADER.accept(
                Thread.currentThread().getContextClassLoader(), jarDependencies);
        jarPaths.addAll(jarDependencies);
    }

    private Config registerPlugin(Config config, Collection<URL> jars) {
        config =
                this.injectJarsToConfig(
                        config, ConfigUtil.joinPath("env", "pipeline", "jars"), jars);
        return this.injectJarsToConfig(
                config, ConfigUtil.joinPath("env", "pipeline", "classpaths"), jars);
    }

    private Config injectJarsToConfig(Config config, String path, Collection<URL> jars) {
        List<URL> validJars = new ArrayList<>();
        for (URL jarUrl : jars) {
            if (new File(jarUrl.getFile()).exists()) {
                validJars.add(jarUrl);
                LOGGER.info("Inject jar to config: {}", jarUrl);
            } else {
                LOGGER.warn("Remove invalid jar when inject jars into config: {}", jarUrl);
            }
        }

        if (config.hasPath(path)) {
            Set<URL> paths =
                    Arrays.stream(config.getString(path).split(";"))
                            .map(
                                    uri -> {
                                        try {
                                            return new URL(uri);
                                        } catch (MalformedURLException e) {
                                            throw new RuntimeException(
                                                    "the uri of jar illegal:" + uri, e);
                                        }
                                    })
                            .collect(Collectors.toSet());
            paths.addAll(validJars);

            config =
                    config.withValue(
                            path,
                            ConfigValueFactory.fromAnyRef(
                                    paths.stream()
                                            .map(URL::toString)
                                            .distinct()
                                            .collect(Collectors.joining(";"))));

        } else {
            config =
                    config.withValue(
                            path,
                            ConfigValueFactory.fromAnyRef(
                                    validJars.stream()
                                            .map(URL::toString)
                                            .distinct()
                                            .collect(Collectors.joining(";"))));
        }
        return config;
    }
}
