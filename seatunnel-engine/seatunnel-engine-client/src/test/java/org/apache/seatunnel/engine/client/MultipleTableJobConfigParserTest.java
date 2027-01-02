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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.ImmutablePair;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.PluginIdentifier;
import org.apache.seatunnel.api.common.multitable.MultiTableFailedTable;
import org.apache.seatunnel.api.common.multitable.MultiTableFailureHelper;
import org.apache.seatunnel.api.common.multitable.MultiTableFailurePhase;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSink;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SupportParallelismInfer;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.core.starter.utils.ConfigBuilder;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.common.config.DryRunSampleConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ParallelismInferConfig;
import org.apache.seatunnel.engine.common.exception.JobDefineCheckException;
import org.apache.seatunnel.engine.common.loader.SeaTunnelChildFirstClassLoader;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import scala.Tuple2;

import java.io.IOException;
import java.io.Serializable;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.IntSupplier;

public class MultipleTableJobConfigParserTest {

    @Test
    public void testSampleDryRunReplacesConfiguredSink() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fake_to_console_multi_table.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        DryRunSampleConfig.configure(jobConfig, 10, false);

        ImmutablePair<List<Action>, Set<URL>> parsed =
                new MultipleTableJobConfigParser(filePath, new IdGenerator(), jobConfig)
                        .parse(null);

        Assertions.assertFalse(parsed.getLeft().isEmpty());
        parsed.getLeft()
                .forEach(
                        action -> {
                            Assertions.assertInstanceOf(SinkAction.class, action);
                            Assertions.assertEquals(
                                    "dry-run-sample",
                                    ((SinkAction<?, ?, ?, ?>) action).getSink().getPluginName());
                            Assertions.assertEquals(1, action.getParallelism());
                        });
        Assertions.assertFalse(jobConfig.getJobContext().isEnableCheckpoint());
    }

    @Test
    public void testSampleDryRunUsesSingleParallelismForConfiguredSources() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fakesource_to_file_complex.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        DryRunSampleConfig.configure(jobConfig, 10, false);

        ImmutablePair<List<Action>, Set<URL>> parsed =
                new MultipleTableJobConfigParser(filePath, new IdGenerator(), jobConfig)
                        .parse(null);

        Assertions.assertEquals(1, parsed.getLeft().size());
        Action sinkAction = parsed.getLeft().get(0);
        Assertions.assertEquals(1, sinkAction.getParallelism());
        Assertions.assertEquals(2, sinkAction.getUpstream().size());
        sinkAction
                .getUpstream()
                .forEach(sourceAction -> Assertions.assertEquals(1, sourceAction.getParallelism()));
    }

    @Test
    public void testSampleDryRunUsesSingleParallelismForConfiguredTransform() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource(
                        "/batch_fake_to_console_with_transform_name.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        DryRunSampleConfig.configure(jobConfig, 10, false);

        ImmutablePair<List<Action>, Set<URL>> parsed =
                new MultipleTableJobConfigParser(filePath, new IdGenerator(), jobConfig)
                        .parse(null);

        Assertions.assertEquals(1, parsed.getLeft().size());
        Action transformAction = parsed.getLeft().get(0).getUpstream().get(0);
        Assertions.assertEquals("t_sql_named", transformAction.getName());
        Assertions.assertEquals(1, transformAction.getParallelism());
    }

    @Test
    public void testUserEnvCannotEnableSampleDryRun() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fake_to_console_multi_table.conf");
        Config baseConfig = ConfigBuilder.of(Paths.get(filePath));
        Config config =
                ConfigFactory.parseString("env { __seatunnel_dry_run_sample = true }")
                        .withFallback(baseConfig);
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());

        ImmutablePair<List<Action>, Set<URL>> parsed =
                new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig).parse(null);

        Assertions.assertFalse(
                DryRunSampleConfig.isEnabled(jobConfig.getEnvOptions()),
                "User env options must not activate sample mode");
        parsed.getLeft()
                .forEach(
                        action ->
                                Assertions.assertNotEquals(
                                        "dry-run-sample",
                                        ((SinkAction<?, ?, ?, ?>) action)
                                                .getSink()
                                                .getPluginName()));
    }

    @Test
    public void testSimpleJobParse() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath = ContentFormatUtilTest.getResource("/batch_fakesource_to_file.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(filePath, new IdGenerator(), jobConfig);
        ImmutablePair<List<Action>, Set<URL>> parse = jobConfigParser.parse(null);
        List<Action> actions = parse.getLeft();
        Assertions.assertEquals(1, actions.size());
        Assertions.assertEquals("Sink[0]-LocalFile-MultiTableSink", actions.get(0).getName());
        Assertions.assertEquals(1, actions.get(0).getUpstream().size());
        Assertions.assertEquals(
                "Source[0]-FakeSource", actions.get(0).getUpstream().get(0).getName());

        Assertions.assertFalse(jobConfig.getJobContext().isEnableCheckpoint());
        Assertions.assertEquals(3, actions.get(0).getUpstream().get(0).getParallelism());
        Assertions.assertEquals(3, actions.get(0).getParallelism());
    }

    @Test
    public void testComplexJobParse() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fakesource_to_file_complex.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(filePath, new IdGenerator(), jobConfig);
        ImmutablePair<List<Action>, Set<URL>> parse = jobConfigParser.parse(null);
        List<Action> actions = parse.getLeft();
        Assertions.assertEquals(1, actions.size());

        Assertions.assertTrue(jobConfig.getJobContext().isEnableCheckpoint());
        Assertions.assertEquals("Sink[0]-LocalFile-fake", actions.get(0).getName());
        Assertions.assertEquals(2, actions.get(0).getUpstream().size());

        String[] expected = {"Source[0]-FakeSource", "Source[1]-FakeSource"};
        String[] actual = {
            actions.get(0).getUpstream().get(0).getName(),
            actions.get(0).getUpstream().get(1).getName()
        };

        Arrays.sort(expected);
        Arrays.sort(actual);

        Assertions.assertArrayEquals(expected, actual);

        Assertions.assertEquals(3, actions.get(0).getUpstream().get(0).getParallelism());
        Assertions.assertEquals(3, actions.get(0).getUpstream().get(1).getParallelism());
        Assertions.assertEquals(3, actions.get(0).getParallelism());
    }

    @Test
    public void testMultipleSinkName() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath = ContentFormatUtilTest.getResource("/batch_fakesource_to_two_file.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(filePath, new IdGenerator(), jobConfig);
        ImmutablePair<List<Action>, Set<URL>> parse = jobConfigParser.parse(null);
        List<Action> actions = parse.getLeft();
        Assertions.assertEquals(2, actions.size());

        // This is union sink
        Assertions.assertEquals("Sink[0]-LocalFile-fake", actions.get(0).getName());

        // This is multiple table sink
        Assertions.assertEquals("Sink[1]-LocalFile-MultiTableSink", actions.get(1).getName());
    }

    @Test
    public void testMultipleTableSourceWithMultiTableSinkParse() throws IOException {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fake_to_console_multi_table.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Config config = ConfigBuilder.of(Paths.get(filePath));
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig);
        ImmutablePair<List<Action>, Set<URL>> parse = jobConfigParser.parse(null);
        List<Action> actions = parse.getLeft();
        Assertions.assertEquals(1, actions.size());
        Assertions.assertEquals("Sink[0]-console-MultiTableSink", actions.get(0).getName());
        Assertions.assertFalse(
                ((SinkAction) actions.get(0)).getSink().createCommitter().isPresent());
        Assertions.assertFalse(
                ((SinkAction) actions.get(0)).getSink().createAggregatedCommitter().isPresent());
    }

    @Test
    public void testDuplicatedTransformInOnePipeline() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource(
                        "/batch_fake_to_console_with_duplicated_transform.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Config config = ConfigBuilder.of(Paths.get(filePath));
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig);
        ImmutablePair<List<Action>, Set<URL>> parse = jobConfigParser.parse(null);
        List<Action> actions = parse.getLeft();
        Assertions.assertEquals("Transform[0]-sql", actions.get(0).getUpstream().get(0).getName());
        Assertions.assertEquals("Transform[1]-sql", actions.get(1).getUpstream().get(0).getName());
    }

    @Test
    public void testTransformNameOverride() throws IOException {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource(
                        "/batch_fake_to_console_with_transform_name.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Config config = ConfigBuilder.of(Paths.get(filePath));
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig);
        ImmutablePair<List<Action>, Set<URL>> parse = jobConfigParser.parse(null);
        List<Action> actions = parse.getLeft();
        Assertions.assertEquals(1, actions.size());
        Assertions.assertEquals("t_sql_named", actions.get(0).getUpstream().get(0).getName());
        Assertions.assertEquals(4, actions.get(0).getUpstream().get(0).getParallelism());
    }

    @Test
    public void testCreateDifferentClassLoader() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath = ContentFormatUtilTest.getResource("/batch_fakesource_to_file.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext(System.currentTimeMillis()));
        final ClassLoader[] classLoaders = new ClassLoader[3];
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(filePath, new IdGenerator(), jobConfig) {
                    @Override
                    public Tuple2<String, List<Tuple2<CatalogTable, Action>>> parseSource(
                            int configIndex, Config sourceConfig, ClassLoader classLoader) {
                        classLoaders[0] = classLoader;
                        return super.parseSource(configIndex, sourceConfig, classLoader);
                    }

                    @Override
                    public void parseTransforms(
                            List<? extends Config> transformConfigs,
                            ClassLoader classLoader,
                            LinkedHashMap<String, List<Tuple2<CatalogTable, Action>>>
                                    tableWithActionMap) {
                        classLoaders[1] = classLoader;
                        super.parseTransforms(transformConfigs, classLoader, tableWithActionMap);
                    }

                    @Override
                    public List<SinkAction<?, ?, ?, ?>> parseSink(
                            int configIndex,
                            Config sinkConfig,
                            ClassLoader classLoader,
                            LinkedHashMap<String, List<Tuple2<CatalogTable, Action>>>
                                    tableWithActionMap) {
                        classLoaders[2] = classLoader;
                        return super.parseSink(
                                configIndex, sinkConfig, classLoader, tableWithActionMap);
                    }
                };
        AtomicInteger getClassLoaderTimes = new AtomicInteger();
        AtomicInteger releaseClassLoaderTimes = new AtomicInteger();
        jobConfigParser.parse(
                new ClassLoaderService() {
                    @Override
                    public ClassLoader getClassLoader(long jobId, Collection<URL> jars) {
                        getClassLoaderTimes.getAndIncrement();
                        return new SeaTunnelChildFirstClassLoader(jars);
                    }

                    @Override
                    public void releaseClassLoader(long jobId, Collection<URL> jars) {
                        releaseClassLoaderTimes.getAndIncrement();
                    }

                    @Override
                    public void close() {}
                });
        Assertions.assertEquals(2, getClassLoaderTimes.get());
        Assertions.assertEquals(2, releaseClassLoaderTimes.get());
        Assertions.assertEquals(classLoaders[0], classLoaders[1]);
        Assertions.assertNotEquals(classLoaders[0], classLoaders[2]);
        Assertions.assertNotEquals(classLoaders[1], classLoaders[2]);
    }

    @Test
    public void testMultipleTableJobConfigWithEnvOptionCheck() {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource(
                        "/batch_fake_to_console_with_error_env_option.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Config config = ConfigBuilder.of(Paths.get(filePath));

        Exception checkExp = null;
        try {
            new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig);
        } catch (Exception e) {
            checkExp = e;
        }
        Assertions.assertInstanceOf(IllegalArgumentException.class, checkExp);
    }

    @Test
    public void testSkipFailedTableWhenContinueOtherTablesEnabled() throws IOException {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fake_to_console_multi_table.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Config baseConfig = ConfigBuilder.of(Paths.get(filePath));
        Config config =
                ConfigFactory.parseString(
                                "env { multi_table { failure_policy = \"CONTINUE_OTHER_TABLES\" } }")
                        .withFallback(baseConfig);
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig) {
                    @Override
                    public Tuple2<String, List<Tuple2<CatalogTable, Action>>> parseSource(
                            int configIndex, Config sourceConfig, ClassLoader classLoader) {
                        Tuple2<String, List<Tuple2<CatalogTable, Action>>> parsedSource =
                                super.parseSource(configIndex, sourceConfig, classLoader);
                        Action action = parsedSource._2().get(0)._2();
                        return new Tuple2<>(
                                parsedSource._1(),
                                Arrays.asList(
                                        new Tuple2<>(mockCatalogTable("table1"), action),
                                        new Tuple2<>(mockCatalogTable("table2"), action),
                                        new Tuple2<>(mockCatalogTable("table3"), action)));
                    }

                    @Override
                    protected Optional<SinkAction<?, ?, ?, ?>> createSinkAction(
                            CatalogTable catalogTable,
                            Set<Action> inputActions,
                            org.apache.seatunnel.api.configuration.ReadonlyConfig readonlyConfig,
                            ClassLoader classLoader,
                            Set<URL> factoryUrls,
                            Set<org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier>
                                    connectorJarIdentifiers,
                            String factoryId,
                            int parallelism,
                            int configIndex) {
                        if (catalogTable.getTablePath().getTableName().equals("table2")) {
                            return Optional.empty();
                        }
                        return super.createSinkAction(
                                catalogTable,
                                inputActions,
                                readonlyConfig,
                                classLoader,
                                factoryUrls,
                                connectorJarIdentifiers,
                                factoryId,
                                parallelism,
                                configIndex);
                    }
                };

        ImmutablePair<List<Action>, Set<URL>> parse = jobConfigParser.parse(null);
        List<Action> actions = parse.getLeft();
        Assertions.assertEquals(1, actions.size());
        Assertions.assertInstanceOf(SinkAction.class, actions.get(0));
        Assertions.assertInstanceOf(MultiTableSink.class, ((SinkAction) actions.get(0)).getSink());
        MultiTableSink multiTableSink = (MultiTableSink) ((SinkAction) actions.get(0)).getSink();
        Assertions.assertEquals(
                2, multiTableSink.getSinks().size(), multiTableSink.getSinks().keySet().toString());
        Assertions.assertFalse(
                multiTableSink.getSinks().keySet().stream()
                        .anyMatch(tablePath -> tablePath.getTableName().equals("table2")));
    }

    @Test
    public void testFailWhenNoSourceTablesRemainAfterDiscovery() throws IOException {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fake_to_console_multi_table.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Config baseConfig = ConfigBuilder.of(Paths.get(filePath));
        Config config =
                ConfigFactory.parseString(
                                "env { multi_table { failure_policy = \"CONTINUE_OTHER_TABLES\" } }")
                        .withFallback(baseConfig);
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig) {
                    @Override
                    public Tuple2<String, List<Tuple2<CatalogTable, Action>>> parseSource(
                            int configIndex, Config sourceConfig, ClassLoader classLoader) {
                        return new Tuple2<>("fake", Collections.emptyList());
                    }
                };

        JobDefineCheckException exception =
                Assertions.assertThrows(
                        JobDefineCheckException.class, () -> jobConfigParser.parse(null));
        Assertions.assertTrue(exception.getMessage().contains("No source tables were available"));
    }

    @Test
    public void testSourceDiscoveryFailedTableIsPropagatedToMultiTableSink() throws IOException {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                ContentFormatUtilTest.getResource("/batch_fake_to_console_multi_table.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Config baseConfig = ConfigBuilder.of(Paths.get(filePath));
        Config config =
                ConfigFactory.parseString(
                                "env { multi_table { failure_policy = \"CONTINUE_OTHER_TABLES\" } }")
                        .withFallback(baseConfig);
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig) {
                    @Override
                    protected Tuple2<
                                    SeaTunnelSource<Object, SourceSplit, Serializable>,
                                    List<CatalogTable>>
                            createAndPrepareSource(
                                    int configIndex,
                                    ReadonlyConfig readonlyConfig,
                                    ClassLoader classLoader,
                                    String factoryId,
                                    Function<PluginIdentifier, SeaTunnelSource>
                                            fallbackCreateSource) {
                        MultiTableFailureHelper.recordFailedTable(
                                MultiTableFailureHelper.buildFailedTable(
                                        "test_db.test_schema.table2",
                                        MultiTableFailurePhase.DISCOVERY,
                                        factoryId,
                                        new RuntimeException("metadata read failed")));
                        return new Tuple2<>(
                                new TestSeaTunnelSource(),
                                Collections.singletonList(mockCatalogTable("table1")));
                    }
                };

        ImmutablePair<List<Action>, Set<URL>> parse = jobConfigParser.parse(null);
        List<Action> actions = parse.getLeft();
        Assertions.assertEquals(1, actions.size());
        Assertions.assertInstanceOf(SinkAction.class, actions.get(0));
        Assertions.assertInstanceOf(MultiTableSink.class, ((SinkAction) actions.get(0)).getSink());
        MultiTableSink multiTableSink = (MultiTableSink) ((SinkAction) actions.get(0)).getSink();
        Assertions.assertEquals(1, multiTableSink.getSinks().size());
        Assertions.assertEquals(1, multiTableSink.getInitialFailedTables().size());
        MultiTableFailedTable failedTable = multiTableSink.getInitialFailedTables().get(0);
        Assertions.assertEquals("test_db.test_schema.table2", failedTable.getTablePath());
        Assertions.assertEquals(MultiTableFailurePhase.DISCOVERY, failedTable.getPhase());
        Assertions.assertTrue(failedTable.getMessageSummary().contains("metadata read failed"));
    }

    @Test
    public void testParallelismInferenceDisabledByDefaultDoesNotInvokeSource() {
        Common.setDeployMode(DeployMode.CLIENT);
        Config config = buildParallelismInferConfig("", "");
        AtomicInteger calls = new AtomicInteger();
        List<Action> sinkActions =
                parseWithInferSource(
                        config,
                        new ParallelismInferConfig(),
                        new TestInferableSeaTunnelSource(
                                () -> {
                                    calls.incrementAndGet();
                                    return 6;
                                }));
        Assertions.assertEquals(0, calls.get());
        Assertions.assertEquals(1, sinkActions.get(0).getParallelism());
        Assertions.assertEquals(1, sinkActions.get(0).getUpstream().get(0).getParallelism());
    }

    @Test
    public void testParallelismInferenceEnabledViaEnvPropagatesToTransformAndSink() {
        Common.setDeployMode(DeployMode.CLIENT);
        Config config =
                buildParallelismInferConfigWithTransform(
                        "parallelism.infer.enabled = true\nparallelism.infer.max-parallelism = 10");
        AtomicInteger calls = new AtomicInteger();
        List<Action> sinkActions =
                parseWithInferSource(
                        config,
                        new ParallelismInferConfig(),
                        new TestInferableSeaTunnelSource(
                                () -> {
                                    calls.incrementAndGet();
                                    return 6;
                                }));
        Assertions.assertEquals(1, calls.get());
        Action sink = sinkActions.get(0);
        Action transform = sink.getUpstream().get(0);
        Action source = transform.getUpstream().get(0);
        Assertions.assertEquals(6, source.getParallelism());
        Assertions.assertEquals(6, transform.getParallelism());
        Assertions.assertEquals(6, sink.getParallelism());
    }

    @Test
    public void testParallelismInferenceCappedByMaxParallelism() {
        Common.setDeployMode(DeployMode.CLIENT);
        Config config =
                buildParallelismInferConfig(
                        "parallelism.infer.enabled = true\nparallelism.infer.max-parallelism = 3",
                        "");
        List<Action> sinkActions =
                parseWithInferSource(
                        config,
                        new ParallelismInferConfig(),
                        new TestInferableSeaTunnelSource(() -> 8));
        Assertions.assertEquals(3, sinkActions.get(0).getUpstream().get(0).getParallelism());
        Assertions.assertEquals(3, sinkActions.get(0).getParallelism());
    }

    @Test
    public void testParallelismInferenceEnvAndServerPriority() {
        Common.setDeployMode(DeployMode.CLIENT);
        ParallelismInferConfig serverEnabled = new ParallelismInferConfig();
        serverEnabled.setEnabled(true);
        serverEnabled.setMaxParallelism(5);

        // No env override -> falls back to server config (enabled=true, max=5)
        List<Action> serverFallback =
                parseWithInferSource(
                        buildParallelismInferConfig("", ""),
                        serverEnabled,
                        new TestInferableSeaTunnelSource(() -> 9));
        Assertions.assertEquals(5, serverFallback.get(0).getUpstream().get(0).getParallelism());

        // Env enabled=false overrides server enabled=true
        AtomicInteger disabledCalls = new AtomicInteger();
        List<Action> envDisablesServer =
                parseWithInferSource(
                        buildParallelismInferConfig("parallelism.infer.enabled = false", ""),
                        serverEnabled,
                        new TestInferableSeaTunnelSource(
                                () -> {
                                    disabledCalls.incrementAndGet();
                                    return 9;
                                }));
        Assertions.assertEquals(0, disabledCalls.get());
        Assertions.assertEquals(1, envDisablesServer.get(0).getUpstream().get(0).getParallelism());

        // Env enabled=true overrides server enabled=false
        ParallelismInferConfig serverDisabled = new ParallelismInferConfig();
        serverDisabled.setEnabled(false);
        serverDisabled.setMaxParallelism(50);
        List<Action> envEnablesServer =
                parseWithInferSource(
                        buildParallelismInferConfig(
                                "parallelism.infer.enabled = true\nparallelism.infer.max-parallelism = 4",
                                ""),
                        serverDisabled,
                        new TestInferableSeaTunnelSource(() -> 9));
        Assertions.assertEquals(4, envEnablesServer.get(0).getUpstream().get(0).getParallelism());
    }

    @Test
    public void testExplicitParallelismOverridesInferenceWithoutCallingSource() {
        Common.setDeployMode(DeployMode.CLIENT);
        AtomicInteger calls = new AtomicInteger();
        TestInferableSeaTunnelSource source =
                new TestInferableSeaTunnelSource(
                        () -> {
                            calls.incrementAndGet();
                            return 8;
                        });

        // Explicit env.parallelism takes precedence
        List<Action> envExplicit =
                parseWithInferSource(
                        buildParallelismInferConfig(
                                "parallelism = 2\nparallelism.infer.enabled = true", ""),
                        new ParallelismInferConfig(),
                        source);
        Assertions.assertEquals(0, calls.get());
        Assertions.assertEquals(2, envExplicit.get(0).getUpstream().get(0).getParallelism());

        // Explicit source.parallelism takes precedence
        List<Action> sourceExplicit =
                parseWithInferSource(
                        buildParallelismInferConfig(
                                "parallelism.infer.enabled = true", "parallelism = 3"),
                        new ParallelismInferConfig(),
                        source);
        Assertions.assertEquals(0, calls.get());
        Assertions.assertEquals(3, sourceExplicit.get(0).getUpstream().get(0).getParallelism());
    }

    @Test
    public void testParallelismInferenceFallbacksValidationAndDryRun() {
        Common.setDeployMode(DeployMode.CLIENT);
        Config enabledConfig = buildParallelismInferConfig("parallelism.infer.enabled = true", "");

        // Non-positive inferred value falls back to 1
        List<Action> zeroResult =
                parseWithInferSource(
                        enabledConfig,
                        new ParallelismInferConfig(),
                        new TestInferableSeaTunnelSource(() -> 0));
        Assertions.assertEquals(1, zeroResult.get(0).getUpstream().get(0).getParallelism());

        // Exception during inference falls back to 1
        List<Action> failedInfer =
                parseWithInferSource(
                        enabledConfig,
                        new ParallelismInferConfig(),
                        new TestInferableSeaTunnelSource(
                                () -> {
                                    throw new RuntimeException("metadata unavailable");
                                }));
        Assertions.assertEquals(1, failedInfer.get(0).getUpstream().get(0).getParallelism());

        // Source not implementing SupportParallelismInfer uses default 1
        List<Action> nonInferable =
                parseWithInferSource(
                        enabledConfig, new ParallelismInferConfig(), new TestSeaTunnelSource());
        Assertions.assertEquals(1, nonInferable.get(0).getUpstream().get(0).getParallelism());

        // Non-positive env max-parallelism fails fast at parser construction
        Config invalidMaxConfig =
                buildParallelismInferConfig(
                        "parallelism.infer.enabled = true\nparallelism.infer.max-parallelism = 0",
                        "");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new MultipleTableJobConfigParser(
                                invalidMaxConfig,
                                new IdGenerator(),
                                jobConfig,
                                Collections.emptyList(),
                                false,
                                Collections.emptyList(),
                                new MetadataConfig(),
                                new ParallelismInferConfig()));

        // Dry-run sample mode forces parallelism=1 without calling inferParallelism()
        AtomicInteger dryRunCalls = new AtomicInteger();
        JobConfig dryRunJobConfig = new JobConfig();
        dryRunJobConfig.setJobContext(new JobContext());
        DryRunSampleConfig.configure(dryRunJobConfig, 10, false);
        MultipleTableJobConfigParser dryRunParser =
                new MultipleTableJobConfigParser(
                        enabledConfig,
                        new IdGenerator(),
                        dryRunJobConfig,
                        Collections.emptyList(),
                        false,
                        Collections.emptyList(),
                        new MetadataConfig(),
                        new ParallelismInferConfig()) {
                    @Override
                    protected Tuple2<
                                    SeaTunnelSource<Object, SourceSplit, Serializable>,
                                    List<CatalogTable>>
                            createAndPrepareSource(
                                    int configIndex,
                                    ReadonlyConfig readonlyConfig,
                                    ClassLoader classLoader,
                                    String factoryId,
                                    Function<PluginIdentifier, SeaTunnelSource>
                                            fallbackCreateSource) {
                        return new Tuple2<>(
                                new TestInferableSeaTunnelSource(
                                        () -> {
                                            dryRunCalls.incrementAndGet();
                                            return 6;
                                        }),
                                Collections.singletonList(mockCatalogTable("table1")));
                    }
                };
        List<Action> dryRunSinks = dryRunParser.parse(null).getLeft();
        Assertions.assertEquals(0, dryRunCalls.get());
        Assertions.assertEquals(1, dryRunSinks.get(0).getUpstream().get(0).getParallelism());
        Assertions.assertEquals(1, dryRunSinks.get(0).getParallelism());
    }

    @Test
    public void testInferParallelismPropagatesCancellationInsteadOfFallback() {
        Config config = buildParallelismInferConfig("  parallelism.infer.enabled = true", "");
        Assertions.assertThrows(
                CancellationException.class,
                () ->
                        parseWithInferSource(
                                config,
                                new ParallelismInferConfig(),
                                new TestInferableSeaTunnelSource(
                                        () -> {
                                            throw new CancellationException("submission cancelled");
                                        })));
    }

    @Test
    public void testClientJobExecutionEnvironmentReadsLocalConfigAndSupportsEnvOverride()
            throws IOException {
        Path noInferEnvJob = Files.createTempFile("client-infer-default-", ".conf");
        Path overrideEnableJob = Files.createTempFile("client-infer-override-on-", ".conf");
        Path overrideDisableJob = Files.createTempFile("client-infer-override-off-", ".conf");
        try {
            Files.write(
                    noInferEnvJob,
                    ("env {\n  job.mode = \"BATCH\"\n}\n"
                                    + "source { FakeSource { row.num = 1 } }\n"
                                    + "sink { Console {} }\n")
                            .getBytes(StandardCharsets.UTF_8));
            Files.write(
                    overrideEnableJob,
                    ("env {\n"
                                    + "  job.mode = \"BATCH\"\n"
                                    + "  parallelism.infer.enabled = true\n"
                                    + "  parallelism.infer.max-parallelism = 3\n"
                                    + "}\n"
                                    + "source { FakeSource { row.num = 1 } }\n"
                                    + "sink { Console {} }\n")
                            .getBytes(StandardCharsets.UTF_8));
            Files.write(
                    overrideDisableJob,
                    ("env {\n"
                                    + "  job.mode = \"BATCH\"\n"
                                    + "  parallelism.infer.enabled = false\n"
                                    + "}\n"
                                    + "source { FakeSource { row.num = 1 } }\n"
                                    + "sink { Console {} }\n")
                            .getBytes(StandardCharsets.UTF_8));

            SeaTunnelConfig localEnabledConfig = new SeaTunnelConfig();
            localEnabledConfig.getEngineConfig().getParallelismInferConfig().setEnabled(true);
            localEnabledConfig.getEngineConfig().getParallelismInferConfig().setMaxParallelism(5);

            MultipleTableJobConfigParser cliDefaultParser =
                    createClientParser(noInferEnvJob, localEnabledConfig);
            Assertions.assertEquals(
                    5,
                    cliDefaultParser.getParallelism(
                            ReadonlyConfig.fromMap(Collections.emptyMap()),
                            new TestInferableSeaTunnelSource(() -> 8)));

            MultipleTableJobConfigParser cliOverrideDisableParser =
                    createClientParser(overrideDisableJob, localEnabledConfig);
            Assertions.assertEquals(
                    1,
                    cliOverrideDisableParser.getParallelism(
                            ReadonlyConfig.fromMap(Collections.emptyMap()),
                            new TestInferableSeaTunnelSource(() -> 8)));

            SeaTunnelConfig localDisabledConfig = new SeaTunnelConfig();
            localDisabledConfig.getEngineConfig().getParallelismInferConfig().setEnabled(false);

            MultipleTableJobConfigParser cliOverrideEnableParser =
                    createClientParser(overrideEnableJob, localDisabledConfig);
            Assertions.assertEquals(
                    3,
                    cliOverrideEnableParser.getParallelism(
                            ReadonlyConfig.fromMap(Collections.emptyMap()),
                            new TestInferableSeaTunnelSource(() -> 8)));
        } finally {
            Files.deleteIfExists(noInferEnvJob);
            Files.deleteIfExists(overrideEnableJob);
            Files.deleteIfExists(overrideDisableJob);
        }
    }

    private MultipleTableJobConfigParser createClientParser(
            Path jobFile, SeaTunnelConfig localSeaTunnelConfig) {
        class ExposedClientJobExecutionEnvironment extends ClientJobExecutionEnvironment {
            ExposedClientJobExecutionEnvironment() {
                super(
                        new JobConfig(),
                        jobFile.toString(),
                        Collections.emptyList(),
                        Mockito.mock(SeaTunnelHazelcastClient.class),
                        localSeaTunnelConfig,
                        1L);
            }

            MultipleTableJobConfigParser exposedParser() {
                return getJobConfigParser();
            }
        }
        return new ExposedClientJobExecutionEnvironment().exposedParser();
    }

    private Config buildParallelismInferConfig(String envExtra, String sourceExtra) {
        return ConfigFactory.parseString(
                "env {\n"
                        + "  job.mode = \"BATCH\"\n"
                        + envExtra
                        + "\n}\n"
                        + "source {\n"
                        + "  FakeSource {\n"
                        + "    plugin_output = \"fake\"\n"
                        + "    row.num = 10\n"
                        + "    schema = { fields { name = \"string\" } }\n"
                        + sourceExtra
                        + "\n  }\n"
                        + "}\n"
                        + "sink {\n"
                        + "  Console { plugin_input = \"fake\" }\n"
                        + "}\n");
    }

    private Config buildParallelismInferConfigWithTransform(String envExtra) {
        return ConfigFactory.parseString(
                "env {\n"
                        + "  job.mode = \"BATCH\"\n"
                        + envExtra
                        + "\n}\n"
                        + "source {\n"
                        + "  FakeSource {\n"
                        + "    plugin_output = \"fake\"\n"
                        + "    row.num = 10\n"
                        + "    schema = { fields { name = \"string\" } }\n"
                        + "  }\n"
                        + "}\n"
                        + "transform {\n"
                        + "  Copy {\n"
                        + "    plugin_input = \"fake\"\n"
                        + "    plugin_output = \"copied\"\n"
                        + "    src_field = \"name\"\n"
                        + "    dest_field = \"name_copy\"\n"
                        + "  }\n"
                        + "}\n"
                        + "sink {\n"
                        + "  Console { plugin_input = \"copied\" }\n"
                        + "}\n");
    }

    private List<Action> parseWithInferSource(
            Config config,
            ParallelismInferConfig inferConfig,
            SeaTunnelSource<Object, SourceSplit, Serializable> source) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        MultipleTableJobConfigParser parser =
                new MultipleTableJobConfigParser(
                        config,
                        new IdGenerator(),
                        jobConfig,
                        Collections.emptyList(),
                        false,
                        Collections.emptyList(),
                        new MetadataConfig(),
                        inferConfig) {
                    @Override
                    protected Tuple2<
                                    SeaTunnelSource<Object, SourceSplit, Serializable>,
                                    List<CatalogTable>>
                            createAndPrepareSource(
                                    int configIndex,
                                    ReadonlyConfig readonlyConfig,
                                    ClassLoader classLoader,
                                    String factoryId,
                                    Function<PluginIdentifier, SeaTunnelSource>
                                            fallbackCreateSource) {
                        return new Tuple2<>(
                                source, Collections.singletonList(mockCatalogTable("table1")));
                    }
                };
        return parser.parse(null).getLeft();
    }

    private CatalogTable mockCatalogTable(String tableName) {
        return CatalogTable.of(
                TableIdentifier.of(
                        "test_catalog", TablePath.of("test_db", "test_schema", tableName)),
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 0L, true, null, null))
                        .build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    private static class TestInferableSeaTunnelSource extends TestSeaTunnelSource
            implements SupportParallelismInfer {
        private final IntSupplier inferSupplier;

        private TestInferableSeaTunnelSource(IntSupplier inferSupplier) {
            this.inferSupplier = inferSupplier;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.singletonList(
                    CatalogTable.of(
                            TableIdentifier.of(
                                    "test_catalog",
                                    TablePath.of("test_db", "test_schema", "table1")),
                            TableSchema.builder()
                                    .column(
                                            PhysicalColumn.of(
                                                    "name",
                                                    BasicType.STRING_TYPE,
                                                    0L,
                                                    true,
                                                    null,
                                                    null))
                                    .build(),
                            Collections.emptyMap(),
                            Collections.emptyList(),
                            ""));
        }

        @Override
        public int inferParallelism() {
            return inferSupplier.getAsInt();
        }
    }

    private static class TestSeaTunnelSource
            implements SeaTunnelSource<Object, SourceSplit, Serializable> {

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public SourceReader<Object, SourceSplit> createReader(SourceReader.Context readerContext) {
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
        public String getPluginName() {
            return "TestSource";
        }
    }
}
