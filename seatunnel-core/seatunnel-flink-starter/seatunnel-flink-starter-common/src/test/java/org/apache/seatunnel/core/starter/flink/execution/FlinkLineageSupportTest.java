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

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.lineage.LineageConfig;
import org.apache.seatunnel.lineage.LineageDataset;
import org.apache.seatunnel.lineage.LineageDatasetFactory;
import org.apache.seatunnel.lineage.LineageOutputStatistics;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.JobID;
import org.apache.flink.core.execution.DetachedJobExecutionResult;
import org.apache.flink.util.OptionalFailure;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

class FlinkLineageSupportTest {

    @Test
    void extractorFailureDoesNotDiscardOtherConnectors() {
        Config bad = ConfigFactory.parseString("plugin_name=bad, password=fixture-secret");
        Config good = ConfigFactory.parseString("plugin_name=good");
        LineageDataset dataset = LineageDataset.of("mysql://db", "orders");
        Logger logger = (Logger) LogManager.getLogger(FlinkExecution.class);
        Level originalLevel = logger.getLevel();
        AtomicReference<LogEvent> warning = new AtomicReference<>();
        AbstractAppender appender =
                new AbstractAppender("lineage-test", null, PatternLayout.createDefaultLayout()) {
                    @Override
                    public void append(LogEvent event) {
                        warning.set(event.toImmutable());
                    }
                };
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.WARN);
        try (MockedStatic<LineageDatasetFactory> factory =
                Mockito.mockStatic(LineageDatasetFactory.class)) {
            factory.when(() -> LineageDatasetFactory.fromConnectorOptions(Mockito.anyMap()))
                    .thenAnswer(
                            invocation -> {
                                Map<?, ?> options = invocation.getArgument(0);
                                if ("bad".equals(options.get("plugin_name"))) {
                                    throw new IllegalStateException("fixture-secret");
                                }
                                return Collections.singletonList(dataset);
                            });
            List<LineageDataset> actual =
                    FlinkExecution.collectLineageDatasets(Arrays.asList(bad, good), "source");
            Assertions.assertEquals(Collections.singletonList(dataset), actual);
            Assertions.assertNotNull(warning.get());
            Assertions.assertTrue(
                    warning.get()
                            .getMessage()
                            .getFormattedMessage()
                            .contains("source connector #1"));
            Assertions.assertFalse(
                    warning.get().getMessage().getFormattedMessage().contains("fixture-secret"));
            Assertions.assertNull(
                    warning.get().getThrown(), "the exception can contain credentials");
        } finally {
            logger.removeAppender(appender);
            logger.setLevel(originalLevel);
            appender.stop();
        }
    }

    @Test
    void shouldNotParseInactiveLineageOptions() {
        Map<String, Object> jobOptions = new LinkedHashMap<>();
        jobOptions.put(LineageConfig.ENABLED, false);
        jobOptions.put(LineageConfig.TIMEOUT_MS, "not-a-number");

        LineageConfig config =
                FlinkLineageSupport.resolveConfig(
                        jobOptions,
                        Collections.<String, Object>emptyMap(),
                        Collections.<String, Object>emptyMap());

        Assertions.assertFalse(config.enabled());
    }

    @Test
    void shouldRequireExplicitJobOptInEvenWhenEnvironmentOrClusterEnablesLineage() {
        Map<String, Object> clusterOptions = Collections.singletonMap(LineageConfig.ENABLED, true);
        Map<String, Object> environment = new LinkedHashMap<>();
        environment.put("OPENLINEAGE_ENABLED", "true");
        environment.put("OPENLINEAGE_URL", "http://127.0.0.1:1");

        LineageConfig environmentOnly =
                FlinkLineageSupport.resolveConfig(
                        Collections.<String, Object>emptyMap(), clusterOptions, environment);
        Assertions.assertFalse(
                environmentOnly.enabled(),
                "an empty job env must stay disabled even when the process and cluster enable lineage");
        Assertions.assertFalse(
                FlinkLineageSupport.isLineageEnabled(
                        Collections.<String, Object>emptyMap(), clusterOptions, environment));

        Map<String, Object> jobOptions = Collections.singletonMap(LineageConfig.ENABLED, true);
        LineageConfig jobConfig =
                FlinkLineageSupport.resolveConfig(jobOptions, clusterOptions, environment);
        Assertions.assertTrue(jobConfig.enabled());
        Assertions.assertEquals("http://127.0.0.1:1", jobConfig.url());

        Map<String, Object> disabledJobOptions =
                Collections.singletonMap(LineageConfig.ENABLED, false);
        Assertions.assertFalse(
                FlinkLineageSupport.isLineageEnabled(
                        disabledJobOptions,
                        clusterOptions,
                        Collections.singletonMap("OPENLINEAGE_ENABLED", true)));
    }

    @Test
    void shouldAcceptJobEnablementAliases() {
        Map<String, Object> dotted = Collections.singletonMap("openlineage.enabled", true);
        Assertions.assertTrue(
                FlinkLineageSupport.resolveConfig(
                                dotted,
                                Collections.<String, Object>emptyMap(),
                                Collections.<String, Object>emptyMap())
                        .enabled());

        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("openlineage", Collections.singletonMap("enabled", true));
        Assertions.assertTrue(
                FlinkLineageSupport.resolveConfig(
                                nested,
                                Collections.<String, Object>emptyMap(),
                                Collections.<String, Object>emptyMap())
                        .enabled());

        Map<String, Object> underscoredDotted =
                Collections.singletonMap("openlineage_enabled".replace('_', '.'), true);
        Assertions.assertTrue(
                FlinkLineageSupport.isLineageEnabled(
                        underscoredDotted,
                        Collections.<String, Object>emptyMap(),
                        Collections.<String, Object>emptyMap()));
    }

    @Test
    void unsupportedStarterWarnsOnlyWhenTheJobExplicitlyEnablesLineage() {
        Logger logger = (Logger) LogManager.getLogger(FlinkLineageSupport.class);
        Level originalLevel = logger.getLevel();
        AtomicReference<LogEvent> warning = new AtomicReference<>();
        AbstractAppender appender =
                new AbstractAppender(
                        "lineage-unsupported-test", null, PatternLayout.createDefaultLayout()) {
                    @Override
                    public void append(LogEvent event) {
                        warning.set(event.toImmutable());
                    }
                };
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.WARN);
        try {
            FlinkLineageSupport.warnIfEnabledButUnsupported(Collections.emptyMap());
            Assertions.assertNull(
                    warning.get(),
                    "environment or cluster enablement must not warn on an unsupported starter");

            FlinkLineageSupport.warnIfEnabledButUnsupported(
                    Collections.singletonMap(LineageConfig.ENABLED, true));
            Assertions.assertNotNull(warning.get());
            Assertions.assertTrue(
                    warning.get().getMessage().getFormattedMessage().contains("does not support"));
        } finally {
            logger.removeAppender(appender);
            logger.setLevel(originalLevel);
            appender.stop();
        }
    }

    @Test
    void singleOutputStatisticsReadSinkCountersAndSkipMultiOutputTotals() {
        Map<String, OptionalFailure<Object>> counters = new HashMap<>();
        counters.put(MetricNames.SINK_WRITE_COUNT, OptionalFailure.of((Object) 3L));
        counters.put(MetricNames.SINK_WRITE_BYTES, OptionalFailure.of((Object) 12L));
        JobExecutionResult attached = new JobExecutionResult(new JobID(), 1L, counters);

        LineageOutputStatistics statistics =
                FlinkLineageSupport.singleOutputStatistics(attached, true);
        Assertions.assertNotNull(statistics);
        Assertions.assertEquals(3L, statistics.rowCount());
        Assertions.assertEquals(12L, statistics.size());

        Assertions.assertNull(FlinkLineageSupport.singleOutputStatistics(attached, false));
        Assertions.assertNull(FlinkLineageSupport.singleOutputStatistics(attached, 2));
        Assertions.assertNull(
                FlinkLineageSupport.singleOutputStatistics(
                        new DetachedJobExecutionResult(new JobID()), 1));
    }

    @Test
    void sinkLineageOmitsStatisticsWhenConsoleAlsoWritesInEitherOrder() {
        Config lineage =
                ConfigFactory.parseString(
                        "plugin_name = paimon, catalog_name = test, database = dw, table = orders");
        Config console = ConfigFactory.parseString("plugin_name = Console");

        FlinkExecution.SinkLineage first =
                FlinkExecution.collectSinkLineage(Arrays.asList(lineage, console));
        FlinkExecution.SinkLineage second =
                FlinkExecution.collectSinkLineage(Arrays.asList(console, lineage));
        FlinkExecution.SinkLineage control =
                FlinkExecution.collectSinkLineage(Collections.singletonList(lineage));

        Assertions.assertEquals(1, first.datasets.size());
        Assertions.assertFalse(
                first.statisticsAttributable,
                "Console writes still contribute to job-wide counters");
        Assertions.assertEquals(1, second.datasets.size());
        Assertions.assertFalse(second.statisticsAttributable);
        Assertions.assertEquals(1, control.datasets.size());
        Assertions.assertTrue(control.statisticsAttributable);
    }

    @Test
    void shouldRejectJobTokenEvenWhenLineageIsDisabled() {
        Map<String, Object> jobOptions = new LinkedHashMap<>();
        jobOptions.put(LineageConfig.AUTH_TOKEN, "job-token");
        jobOptions.put(LineageConfig.ENABLED, false);

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        FlinkLineageSupport.resolveConfig(
                                jobOptions,
                                Collections.<String, Object>emptyMap(),
                                Collections.<String, Object>emptyMap()));
    }

    /**
     * This starter compiles against Flink 1.15, which has no {@code JobStatusHook}, so its {@code
     * FlinkLineageHooks} answers that lineage is unsupported and {@code FlinkExecution} warns
     * instead of reporting. The 1.20 starter overrides that class and asserts the opposite; the
     * registration path itself is covered there.
     */
    /**
     * Flink 1.13 and 1.15 share this constructor. Lineage is unsupported there, so an enabled job
     * with illegal timeout, retry or URL values must still construct. The warning is the only
     * effect. A job auth token is still rejected.
     */
    @Test
    void unsupportedStarterDoesNotFailConstructionWhenLineageOptionsAreIllegal() {
        Assertions.assertFalse(FlinkLineageSupport.isSupported());
        Config config =
                ConfigFactory.parseString(
                        "env { openlineage_enabled=true, openlineage_timeout_ms=\"10s\","
                                + " openlineage_retry_times=-1, openlineage_url=\"not a url\" }\n"
                                + "source { FakeSource {} }\n"
                                + "sink { Console {} }");
        Assertions.assertDoesNotThrow(() -> construct(config));
    }

    @Test
    void unsupportedStarterStillRejectsAJobAuthToken() {
        Config config =
                ConfigFactory.parseString(
                        "env { openlineage_enabled=false, openlineage_auth_token=job-token }\n"
                                + "source { FakeSource {} }\n"
                                + "sink { Console {} }");
        IllegalArgumentException error =
                Assertions.assertThrows(IllegalArgumentException.class, () -> construct(config));
        Assertions.assertTrue(error.getMessage().contains(LineageConfig.AUTH_TOKEN));
    }

    private static void construct(Config config) {
        FlinkRuntimeEnvironment runtime = Mockito.mock(FlinkRuntimeEnvironment.class);
        try (MockedStatic<Common> common = Mockito.mockStatic(Common.class);
                MockedStatic<FlinkRuntimeEnvironment> environments =
                        Mockito.mockStatic(FlinkRuntimeEnvironment.class);
                MockedConstruction<SourceExecuteProcessor> ignoredSources =
                        Mockito.mockConstruction(SourceExecuteProcessor.class);
                MockedConstruction<TransformExecuteProcessor> ignoredTransforms =
                        Mockito.mockConstruction(TransformExecuteProcessor.class);
                MockedConstruction<SinkExecuteProcessor> ignoredSinks =
                        Mockito.mockConstruction(SinkExecuteProcessor.class)) {
            common.when(Common::appStarterDir).thenReturn(Paths.get("."));
            common.when(Common::getPluginsJarDependenciesWithoutConnectorDependency)
                    .thenReturn(Collections.emptyList());
            common.when(Common::getLibJars).thenReturn(Collections.emptyList());
            environments
                    .when(() -> FlinkRuntimeEnvironment.getInstance(Mockito.any(Config.class)))
                    .thenReturn(runtime);
            new FlinkExecution(config);
        }
    }

    @Test
    void shouldReportTheStatusHookApiAsUnsupportedOnThisStarter() {
        Assertions.assertFalse(
                FlinkLineageSupport.isSupported(),
                "a starter compiled against Flink 1.15 cannot register a job status hook");
    }

    @Test
    void shouldDetectAttachedExecutionResult() {
        JobExecutionResult attached =
                new JobExecutionResult(new JobID(), 1L, Collections.emptyMap());
        DetachedJobExecutionResult detached = new DetachedJobExecutionResult(new JobID());

        Assertions.assertTrue(FlinkLineageSupport.isAttachedJobExecutionResult(attached, null));
        Assertions.assertFalse(FlinkLineageSupport.isAttachedJobExecutionResult(detached, null));
        Assertions.assertFalse(
                FlinkLineageSupport.isAttachedJobExecutionResult(
                        attached, new IllegalStateException("job failed")));
        Assertions.assertFalse(FlinkLineageSupport.isAttachedJobExecutionResult(null, null));
    }

    /**
     * Reproduces the exception chain a real detached submission produces when the hook class is not
     * on the JobManager. Flink surfaces only a bare ClassNotFoundException from
     * JobSubmitHandler.loadJobGraph, which names the class but never mentions lineage or the fix.
     */
    @Test
    void explainsAJobManagerThatCannotLoadTheStatusHook() {
        String hookClass = FlinkLineageSupport.HOOK_HANDLER_CLASS;
        Exception submissionFailure =
                new RuntimeException(
                        "Failed to submit JobGraph.",
                        new RuntimeException(
                                "Failed to deserialize JobGraph.",
                                new ClassNotFoundException(hookClass)));

        String hint = FlinkLineageSupport.describeMissingHookClass(submissionFailure);

        Assertions.assertNotNull(hint);
        Assertions.assertTrue(hint.contains("$FLINK_HOME/lib"), "must say where to install it");
        Assertions.assertTrue(
                hint.contains("seatunnel-lineage-flink"), "must name the artifact to install");
        Assertions.assertTrue(
                hint.contains("openlineage_enabled=false"),
                "must offer a way to submit without it");
        Assertions.assertTrue(hint.contains(hookClass), "must name the class Flink could not load");
    }

    /**
     * The deployment this hint exists for is a session cluster submitted over REST, where the
     * JobManager-side failure never crosses the wire as an exception object: the client sees a REST
     * exception whose message carries the server-side stack trace as text. Matching on the
     * exception type alone would leave exactly that deployment with the bare submission error.
     */
    @Test
    void explainsAMissingHookRelayedAsTextAcrossTheRestBoundary() {
        String hookClass = FlinkLineageSupport.HOOK_HANDLER_CLASS;
        Exception submissionFailure =
                new RuntimeException(
                        "Failed to submit job.",
                        new IllegalStateException(
                                "[Internal server error., <Exception on server side:"
                                        + " org.apache.flink.runtime.rest.handler.RestHandlerException:"
                                        + " Could not deserialize JobGraph."
                                        + " Caused by: java.lang.ClassNotFoundException: "
                                        + hookClass
                                        + ">]"));

        String hint = FlinkLineageSupport.describeMissingHookClass(submissionFailure);

        Assertions.assertNotNull(hint, "a class-loading failure relayed as text must be explained");
        Assertions.assertTrue(hint.contains("$FLINK_HOME/lib"), "must say where to install it");
        Assertions.assertTrue(hint.contains(hookClass), "must name the class Flink could not load");
    }

    @Test
    void leavesUnrelatedSubmissionFailuresUntouched() {
        Assertions.assertNull(
                FlinkLineageSupport.describeMissingHookClass(
                        new RuntimeException(
                                "Failed to submit JobGraph.",
                                new ClassNotFoundException("com.example.SomeConnector"))));
        Assertions.assertNull(
                FlinkLineageSupport.describeMissingHookClass(
                        new IllegalStateException("Recovery is suppressed")));
        Assertions.assertNull(FlinkLineageSupport.describeMissingHookClass(null));
        // A relayed trace can name several failures at once. The hook class must be the one that
        // could not be loaded; a different missing class in the same text is a different problem,
        // and the caller reports this hint as the top-level failure message.
        Assertions.assertNull(
                FlinkLineageSupport.describeMissingHookClass(
                        new IllegalStateException(
                                "[Internal server error., <Exception on server side:"
                                        + " java.lang.ClassNotFoundException:"
                                        + " com.example.SomeConnector at"
                                        + " JobSubmitHandler.loadJobGraph; JobGraph hooks: ["
                                        + FlinkLineageSupport.HOOK_HANDLER_CLASS
                                        + "]>]")));
        // Naming the hook class is not enough on its own: only a class-loading failure means the
        // artifact is missing from the JobManager.
        Assertions.assertNull(
                FlinkLineageSupport.describeMissingHookClass(
                        new IllegalStateException(
                                "Could not serialize "
                                        + FlinkLineageSupport.HOOK_HANDLER_CLASS
                                        + ": java.io.NotSerializableException")));
    }
}
