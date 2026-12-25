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
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.lineage.LineageConfig;
import org.apache.seatunnel.lineage.LineageDataset;
import org.apache.seatunnel.lineage.LineageDatasetExtractor;
import org.apache.seatunnel.lineage.LineageEvent;
import org.apache.seatunnel.lineage.LineageEventType;
import org.apache.seatunnel.lineage.flink.LineageJobStatusHook;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.accumulators.IntCounter;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.core.execution.DetachedJobExecutionResult;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.JobListener;
import org.apache.flink.core.execution.JobStatusHook;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.util.OptionalFailure;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Covers the lineage registration path against a Flink runtime that actually has the status-hook
 * API.
 *
 * <p>{@code seatunnel-flink-starter-common} compiles against Flink 1.15, which has no {@code
 * JobStatusHook}: there {@code FlinkLineageHooks} reports lineage as unsupported, so the same
 * assertions could only ever be skipped. This module carries the {@code FlinkLineageHooks} that
 * does the real registration, and is the only place the hook and the result listener are reachable
 * at all.
 */
public class FlinkLineageRegistrationTest {

    @BeforeEach
    void resetBackend() {
        RecordingLineageBackend.reset();
    }

    public static final class ThrowingExtractor implements LineageDatasetExtractor {
        static final AtomicInteger CALLS = new AtomicInteger();

        @Override
        public boolean supports(String pluginName, Map<String, ?> options) {
            return "fixturethrowing".equals(pluginName);
        }

        @Override
        public List<LineageDataset> extract(Map<String, ?> options) {
            CALLS.incrementAndGet();
            throw new IllegalStateException("extractor failure");
        }
    }

    @Test
    void constructsTheJobWhenAnExtractorFails() {
        ThrowingExtractor.CALLS.set(0);
        Config config =
                ConfigFactory.parseString(
                        "env { openlineage_enabled=true, openlineage_url=\"http://127.0.0.1:1\" }\n"
                                + "source { fixturethrowing {} }\n"
                                + "sink { paimon { catalog_name=test, database=dw, table=orders } }");
        FlinkRuntimeEnvironment runtime = Mockito.mock(FlinkRuntimeEnvironment.class);
        try (MockedStatic<Common> common = Mockito.mockStatic(Common.class);
                MockedStatic<FlinkRuntimeEnvironment> environments =
                        Mockito.mockStatic(FlinkRuntimeEnvironment.class);
                MockedConstruction<SourceExecuteProcessor> sources =
                        Mockito.mockConstruction(SourceExecuteProcessor.class);
                MockedConstruction<TransformExecuteProcessor> transforms =
                        Mockito.mockConstruction(TransformExecuteProcessor.class);
                MockedConstruction<SinkExecuteProcessor> sinks =
                        Mockito.mockConstruction(SinkExecuteProcessor.class)) {
            common.when(Common::appStarterDir).thenReturn(Paths.get("."));
            common.when(Common::getPluginsJarDependenciesWithoutConnectorDependency)
                    .thenReturn(Collections.emptyList());
            common.when(Common::getLibJars).thenReturn(Collections.emptyList());
            environments
                    .when(() -> FlinkRuntimeEnvironment.getInstance(Mockito.any(Config.class)))
                    .thenReturn(runtime);

            Assertions.assertDoesNotThrow(() -> new FlinkExecution(config));
            Assertions.assertEquals(1, ThrowingExtractor.CALLS.get());
            Assertions.assertEquals(1, sources.constructed().size());
            Assertions.assertEquals(1, transforms.constructed().size());
            Assertions.assertEquals(1, sinks.constructed().size());
            Mockito.verify(sources.constructed().get(0)).setRuntimeEnvironment(runtime);
            Mockito.verify(transforms.constructed().get(0)).setRuntimeEnvironment(runtime);
            Mockito.verify(sinks.constructed().get(0)).setRuntimeEnvironment(runtime);
        }
    }

    @Test
    void detectsTheStatusHookApiOnFlink20() {
        Assertions.assertTrue(FlinkLineageSupport.isSupported());
    }

    @Test
    void keepsFlinkCallbacksBestEffortWhenTheLineageBackendFails() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        StreamGraph streamGraph = Assertions.assertDoesNotThrow(() -> register(environment));

        Assertions.assertNotNull(streamGraph);
        Assertions.assertEquals(1, environment.getJobListeners().size());
        JobListener listener = environment.getJobListeners().get(0);
        Map<String, OptionalFailure<Object>> accumulatorResults = new HashMap<>();
        accumulatorResults.put(
                MetricNames.SINK_WRITE_COUNT, OptionalFailure.of((Object) Long.valueOf(1L)));
        JobExecutionResult attached = new JobExecutionResult(new JobID(), 1L, accumulatorResults);
        Assertions.assertDoesNotThrow(() -> listener.onJobExecuted(attached, null));
        Assertions.assertDoesNotThrow(
                () -> listener.onJobExecuted(new DetachedJobExecutionResult(new JobID()), null));

        JobStatusHook hook = registeredHook(streamGraph);
        Assertions.assertDoesNotThrow(() -> hook.onFinished(new JobID()));
        Assertions.assertDoesNotThrow(
                () -> hook.onFailed(new JobID(), new IllegalStateException("failed")));
        Assertions.assertDoesNotThrow(() -> hook.onCanceled(new JobID()));
    }

    /**
     * An attached hook owns COMPLETE. When the client is gone, the JobManager still closes the run
     * once, without statistics.
     */
    @Test
    void attachedHookEmitsCompleteWhenTheClientIsGone() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        org.apache.flink.configuration.Configuration overrides =
                new org.apache.flink.configuration.Configuration();
        overrides.set(DeploymentOptions.ATTACHED, true);
        environment.configure(overrides);
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START), recordedEventTypes());

        JobStatusHook hook = registeredHook(streamGraph);
        Assertions.assertTrue(hook instanceof LineageJobStatusHook);
        hook.onFinished(new JobID());
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.COMPLETE),
                recordedEventTypes());
        Assertions.assertNull(onlyComplete().outputs().get(0).outputStatistics());
    }

    /** A detached hook still owns COMPLETE, without output statistics. */
    @Test
    void detachedHookEmitsCompleteWithoutTheClient() throws Exception {
        StreamExecutionEnvironment environment = cliEnvironment("remote", false);
        environment.fromElements(1).print();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START), recordedEventTypes());

        JobID jobId = new JobID();
        registeredHook(streamGraph).onFinished(jobId);
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.COMPLETE),
                recordedEventTypes());
        LineageEvent complete = RecordingLineageBackend.EVENTS.get(1);
        Assertions.assertEquals(
                jobId.toString(),
                complete.runProperties().get(LineageJobStatusHook.FLINK_JOB_ID_PROPERTY));
        Assertions.assertNull(complete.outputs().get(0).outputStatistics());
    }

    @Test
    void detachedClientDoesNotEmitComplete() {
        StreamExecutionEnvironment environment = cliEnvironment("remote", false);
        environment.fromElements(1).print();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);
        environment.getJobListeners().get(0).onJobSubmitted(null, null);
        environment
                .getJobListeners()
                .get(0)
                .onJobExecuted(new DetachedJobExecutionResult(new JobID()), null);
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START),
                recordedEventTypes(),
                "a detached client must leave COMPLETE to the JobManager hook");
    }

    @Test
    void attachedClientDoesNotEmitComplete() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);
        environment.getJobListeners().get(0).onJobSubmitted(null, null);

        Map<String, OptionalFailure<Object>> counters = new HashMap<>();
        counters.put(MetricNames.SINK_WRITE_COUNT, OptionalFailure.of((Object) 3L));
        counters.put(MetricNames.SINK_WRITE_BYTES, OptionalFailure.of((Object) 12L));
        environment
                .getJobListeners()
                .get(0)
                .onJobExecuted(new JobExecutionResult(new JobID(), 1L, counters), null);

        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START),
                recordedEventTypes(),
                "an attached client must leave COMPLETE to the JobManager hook");

        JobID jobId = new JobID();
        registeredHook(streamGraph).onFinished(jobId);
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        LineageEvent complete = onlyComplete();
        Assertions.assertNull(complete.outputs().get(0).outputStatistics());
        Assertions.assertEquals(
                jobId.toString(),
                complete.runProperties().get(LineageJobStatusHook.FLINK_JOB_ID_PROPERTY));
    }

    /**
     * START is sent on the submitting thread, once per output. An unreachable receiver must not
     * make registration wait out a full retry cycle for every remaining output.
     */
    @Test
    @Timeout(5)
    void startLoopStopsAfterTheFirstUnreachableOutput() {
        RecordingLineageBackend.failDelivery = true;
        List<LineageDataset> outputs =
                Arrays.asList(
                        LineageDataset.of("mysql://db", "first"),
                        LineageDataset.of("mysql://db", "second"),
                        LineageDataset.of("mysql://db", "third"),
                        LineageDataset.of("mysql://db", "fourth"));
        register(environmentWithOneSink(), RecordingLineageBackend.NAME, outputs);

        Assertions.assertEquals(1, RecordingLineageBackend.ATTEMPTS.get());
        Assertions.assertTrue(RecordingLineageBackend.EVENTS.isEmpty());
    }

    /**
     * The no-argument {@code getStreamGraph()} clears the environment's transformations, which
     * would leave the caller with an unrunnable job if registration failed afterwards. Lineage must
     * be droppable, so the transformations have to survive registration.
     */
    @Test
    void leavesTheEnvironmentRunnableAfterRegistration() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();

        Assertions.assertNotNull(register(environment));

        Assertions.assertFalse(
                environment.getStreamGraph(false).getStreamNodes().isEmpty(),
                "registration must not consume the transformations the job still needs");
    }

    @Test
    void abortsStartedRunsWhenListenerRegistrationFails() {
        StreamExecutionEnvironment environment = Mockito.spy(environmentWithOneSink());
        Mockito.doThrow(new IllegalStateException("listener registration failed"))
                .when(environment)
                .registerJobListener(Mockito.any());

        Assertions.assertNull(register(environment, RecordingLineageBackend.NAME));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.ABORT),
                recordedEventTypes());
        Assertions.assertEquals(
                RecordingLineageBackend.EVENTS.get(0).runId(),
                RecordingLineageBackend.EVENTS.get(1).runId());
        Assertions.assertFalse(environment.getStreamGraph(false).getStreamNodes().isEmpty());
    }

    @Test
    void abortsStartedRunsWhenStatusHookRegistrationFails() {
        StreamExecutionEnvironment environment = Mockito.spy(environmentWithOneSink());
        StreamGraph graph = Mockito.mock(StreamGraph.class);
        Mockito.doReturn(graph).when(environment).getStreamGraph(false);
        Mockito.doThrow(new IllegalStateException("hook registration failed"))
                .when(graph)
                .registerJobStatusHook(Mockito.any());

        Assertions.assertNull(register(environment, RecordingLineageBackend.NAME));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.ABORT),
                recordedEventTypes());
        Assertions.assertEquals(
                RecordingLineageBackend.EVENTS.get(0).runId(),
                RecordingLineageBackend.EVENTS.get(1).runId());
        Mockito.doCallRealMethod().when(environment).getStreamGraph(false);
        Assertions.assertFalse(environment.getStreamGraph(false).getStreamNodes().isEmpty());
    }

    private static StreamExecutionEnvironment environmentWithOneSink() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        environment.fromElements(1).print();
        return environment;
    }

    /**
     * Builds the CLI-style environment. {@code getExecutionEnvironment()} in a unit-test JVM
     * returns a {@code LocalStreamEnvironment} that forces {@code execution.attached=true}.
     */
    private static StreamExecutionEnvironment cliEnvironment(String target, boolean attached) {
        Configuration configuration = new Configuration();
        configuration.set(DeploymentOptions.TARGET, target);
        configuration.set(DeploymentOptions.ATTACHED, attached);
        StreamExecutionEnvironment environment = new StreamExecutionEnvironment(configuration);
        environment.setParallelism(1);
        return environment;
    }

    /**
     * Mirrors {@code FlinkExecution.execute}: submit the registered graph, close unsubmitted
     * lineage runs if submission throws, then drop the thread-local submission state.
     */
    private static Exception executeLikeFlinkExecution(
            StreamExecutionEnvironment environment, StreamGraph streamGraph) {
        try {
            environment.execute(streamGraph);
            return null;
        } catch (Exception e) {
            FlinkLineageSupport.closeUnsubmittedRuns();
            return e;
        } finally {
            FlinkLineageSupport.clearCurrentSubmission();
        }
    }

    /**
     * A submission that never produces a running job leaves the start events sent at registration
     * describing runs that nothing would ever close: no JobManager hook runs for a job that was
     * never created, so the client is the only side that learns of the failure. The case this
     * exists for is a JobManager without the lineage artifact in its {@code lib/} directory, which
     * this integration deliberately fails the submission over.
     */
    @Test
    void closesTheRunsOfASubmissionThatFailed() {
        StreamExecutionEnvironment environment = environmentWithOneSink();

        Assertions.assertNotNull(register(environment, RecordingLineageBackend.NAME));
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START),
                recordedEventTypes(),
                "the start event is sent before the job is submitted");

        environment.getJobListeners().get(0).onJobSubmitted(null, new IllegalStateException("no"));

        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL),
                recordedEventTypes(),
                "a failed submission must close the runs its start events opened");
    }

    /**
     * The listener keeps the submission state after the thread-local is removed, and the next
     * registration on the same thread does not see the previous run.
     */
    @Test
    void clearsSubmissionStateWithoutDetachingTheListener() {
        StreamExecutionEnvironment first = environmentWithOneSink();
        Assertions.assertNotNull(register(first, RecordingLineageBackend.NAME));
        JobListener listener = first.getJobListeners().get(0);
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START), recordedEventTypes());

        FlinkLineageSupport.clearCurrentSubmission();
        FlinkLineageSupport.closeUnsubmittedRuns();
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START),
                recordedEventTypes(),
                "a cleared thread must not close the previous run");

        listener.onJobSubmitted(null, new IllegalStateException("still owned by the listener"));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL),
                recordedEventTypes(),
                "the listener must close its own submission after the thread-local is gone");

        RecordingLineageBackend.reset();
        StreamExecutionEnvironment second = environmentWithOneSink();
        Assertions.assertNotNull(register(second, RecordingLineageBackend.NAME));
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START),
                recordedEventTypes(),
                "a reused thread must register a new submission");
        FlinkLineageSupport.closeUnsubmittedRuns();
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL), recordedEventTypes());
        Assertions.assertNotEquals(
                listener,
                second.getJobListeners().get(0),
                "the new registration has its own listener");
        FlinkLineageSupport.clearCurrentSubmission();
        FlinkLineageSupport.closeUnsubmittedRuns();
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL),
                recordedEventTypes(),
                "clearing the second submission must not emit another FAIL");
    }

    /** A submitted job is closed by its terminal callback, so nothing may be reported here. */
    @Test
    void leavesTheRunsOpenWhenTheSubmissionSucceeds() {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        Assertions.assertNotNull(register(environment, RecordingLineageBackend.NAME));

        environment.getJobListeners().get(0).onJobSubmitted(null, null);

        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START),
                recordedEventTypes(),
                "a successful submission must not close its own runs");
    }

    /**
     * The Flink CLI local executor rejects {@code execution.attached=false} by throwing before it
     * returns a submission future. {@code onJobSubmitted} never runs, so the starter catch path
     * must close the START events itself.
     */
    @Test
    @Timeout(value = 60, unit = java.util.concurrent.TimeUnit.SECONDS)
    void cliLocalDetachedRejectionClosesTheRunsFromTheCatchPath() {
        StreamExecutionEnvironment environment = cliEnvironment("local", false);
        environment.fromElements(1).print();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START), recordedEventTypes());

        Exception thrown = executeLikeFlinkExecution(environment, streamGraph);
        Assertions.assertNotNull(thrown, "detached local CLI submission must fail");
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL),
                recordedEventTypes(),
                "a synchronous local rejection must close the run exactly once");
        FlinkLineageSupport.closeUnsubmittedRuns();
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL),
                recordedEventTypes(),
                "cleanup must drop the thread-local so a later close cannot re-emit FAIL");
    }

    /**
     * A remote submission failure is reported through {@code onJobSubmitted}. The catch path must
     * see that the listener already closed the runs and must not emit a second FAIL.
     */
    @Test
    @Timeout(value = 90, unit = java.util.concurrent.TimeUnit.SECONDS)
    void remoteDetachedSubmissionFailureEmitsOneFail() {
        Configuration configuration = new Configuration();
        configuration.set(DeploymentOptions.TARGET, "remote");
        configuration.set(DeploymentOptions.ATTACHED, false);
        configuration.set(JobManagerOptions.ADDRESS, "127.0.0.1");
        configuration.set(RestOptions.ADDRESS, "127.0.0.1");
        configuration.set(RestOptions.PORT, 1);
        StreamExecutionEnvironment environment = new StreamExecutionEnvironment(configuration);
        environment.setParallelism(1);
        environment.fromElements(1).print();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);

        Exception thrown = executeLikeFlinkExecution(environment, streamGraph);
        Assertions.assertNotNull(thrown, "an unreachable remote cluster must fail submission");
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL),
                recordedEventTypes(),
                "listener and catch path together must emit exactly one FAIL");
    }

    /**
     * After acceptance the JobManager hook owns COMPLETE; the catch path must not add another
     * terminal, and a living client must not emit a second COMPLETE.
     */
    @Test
    @Timeout(value = 90, unit = java.util.concurrent.TimeUnit.SECONDS)
    void cliLocalAttachedSuccessEmitsStartThenComplete() throws Exception {
        StreamExecutionEnvironment environment = cliEnvironment("local", true);
        environment.fromElements(1).print();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);

        Assertions.assertNull(executeLikeFlinkExecution(environment, streamGraph));
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(10000));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.COMPLETE),
                recordedEventTypes());
        Assertions.assertEquals(
                1,
                recordedEventTypes().stream()
                        .filter(type -> type == LineageEventType.COMPLETE)
                        .count(),
                "an attached success must emit exactly one COMPLETE");
        FlinkLineageSupport.closeUnsubmittedRuns();
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.COMPLETE),
                recordedEventTypes(),
                "cleanup must drop the accepted submission so a later close cannot emit FAIL");
    }

    /**
     * A job that fails after the JobManager accepted it is closed by the status hook. The catch
     * path must leave that single FAIL in place.
     */
    @Test
    @Timeout(value = 90, unit = java.util.concurrent.TimeUnit.SECONDS)
    void cliLocalAttachedFailureAfterAcceptanceEmitsOneHookFail() throws Exception {
        StreamExecutionEnvironment environment = cliEnvironment("local", true);
        environment.setRestartStrategy(RestartStrategies.noRestart());
        environment
                .fromElements(1)
                .map(
                        value -> {
                            throw new RuntimeException("forced job failure");
                        })
                .print();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);

        Exception thrown = executeLikeFlinkExecution(environment, streamGraph);
        Assertions.assertNotNull(thrown);
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(10000));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL),
                recordedEventTypes(),
                "the hook must close a job that failed after accept, without a second FAIL");
    }

    @Test
    void doesNotAttributeJobTotalsToOutputDatasets() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        List<LineageDataset> outputs =
                Arrays.asList(
                        LineageDataset.of("mysql://db", "first"),
                        LineageDataset.of("mysql://db", "second"));
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME, outputs);
        Assertions.assertNotNull(streamGraph);
        environment.getJobListeners().get(0).onJobSubmitted(null, null);
        Map<String, OptionalFailure<Object>> counters = new HashMap<>();
        counters.put(MetricNames.SINK_WRITE_COUNT, OptionalFailure.of((Object) 20L));
        counters.put(MetricNames.SINK_WRITE_BYTES, OptionalFailure.of((Object) 80L));
        environment
                .getJobListeners()
                .get(0)
                .onJobExecuted(new JobExecutionResult(new JobID(), 1L, counters), null);
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.START),
                recordedEventTypes(),
                "the attached client must not close multi-output runs");

        registeredHook(streamGraph).onFinished(new JobID());
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        Assertions.assertEquals(4, RecordingLineageBackend.EVENTS.size());
        int completeCount = 0;
        for (LineageEvent event : RecordingLineageBackend.EVENTS) {
            if (event.eventType() == LineageEventType.COMPLETE) {
                completeCount++;
                Assertions.assertNull(
                        event.outputs().get(0).outputStatistics(),
                        "job-wide totals must not be copied onto each output");
            }
        }
        Assertions.assertEquals(2, completeCount, "each output gets exactly one COMPLETE");
    }

    @Test
    void lineageThenConsoleOmitsJobWideStatistics() throws Exception {
        assertMixedSinkCompleteOmitsJobWideTotals(true);
    }

    @Test
    void consoleThenLineageOmitsJobWideStatistics() throws Exception {
        assertMixedSinkCompleteOmitsJobWideTotals(false);
    }

    @Test
    @Timeout(value = 90, unit = java.util.concurrent.TimeUnit.SECONDS)
    void attachedRuntimeSingleSinkCompleteOmitsStatistics() throws Exception {
        StreamExecutionEnvironment environment = cliEnvironment("local", true);
        environment.fromElements(1, 2, 3).addSink(new CountingSink());
        StreamGraph streamGraph =
                register(
                        environment,
                        RecordingLineageBackend.NAME,
                        Collections.singletonList(LineageDataset.of("mysql://db", "orders")));
        Assertions.assertNotNull(streamGraph);
        Assertions.assertNull(executeLikeFlinkExecution(environment, streamGraph));
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(10000));
        LineageEvent complete = onlyComplete();
        Assertions.assertNull(
                complete.outputs().get(0).outputStatistics(),
                "attached COMPLETE is emitted by the hook and no longer carries sink counters");
        Assertions.assertEquals(
                1,
                recordedEventTypes().stream()
                        .filter(type -> type == LineageEventType.COMPLETE)
                        .count());
    }

    @Test
    @Timeout(value = 90, unit = java.util.concurrent.TimeUnit.SECONDS)
    void attachedRuntimeLineageThenConsoleOmitsJobWideTotals() throws Exception {
        assertRuntimeMixedSinkOmitsJobWideTotals(true);
    }

    @Test
    @Timeout(value = 90, unit = java.util.concurrent.TimeUnit.SECONDS)
    void attachedRuntimeConsoleThenLineageOmitsJobWideTotals() throws Exception {
        assertRuntimeMixedSinkOmitsJobWideTotals(false);
    }

    @Test
    void singleLineageSinkCompleteOmitsStatistics() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        StreamGraph streamGraph =
                register(
                        environment,
                        RecordingLineageBackend.NAME,
                        Collections.singletonList(LineageDataset.of("mysql://db", "orders")));
        Assertions.assertNotNull(streamGraph);
        environment.getJobListeners().get(0).onJobSubmitted(null, null);
        environment.getJobListeners().get(0).onJobExecuted(attachedResult(3L, 12L), null);
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START),
                recordedEventTypes(),
                "the attached client must not send COMPLETE even when counters are available");

        registeredHook(streamGraph).onFinished(new JobID());
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        Assertions.assertNull(onlyComplete().outputs().get(0).outputStatistics());
    }

    /**
     * Flink reports a missing attached result through {@code onJobExecuted(null, error)}. The
     * living client must not send COMPLETE; the hook still closes the finished run once.
     */
    @Test
    void attachedClientMissingResultDoesNotEmitASecondComplete() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);
        JobClient jobClient = Mockito.mock(JobClient.class);
        Mockito.when(jobClient.getJobStatus())
                .thenReturn(CompletableFuture.completedFuture(JobStatus.FINISHED));
        environment.getJobListeners().get(0).onJobSubmitted(jobClient, null);
        environment
                .getJobListeners()
                .get(0)
                .onJobExecuted(null, new IllegalStateException("execution result unavailable"));
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START),
                recordedEventTypes(),
                "a living client that cannot read the result must not send COMPLETE");

        registeredHook(streamGraph).onFinished(new JobID());
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.COMPLETE),
                recordedEventTypes());
        Assertions.assertNull(onlyComplete().outputs().get(0).outputStatistics());
    }

    @Test
    void attachedClientMissingResultDoesNotCompleteAFailedJob() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);
        JobClient jobClient = Mockito.mock(JobClient.class);
        Mockito.when(jobClient.getJobStatus())
                .thenReturn(CompletableFuture.completedFuture(JobStatus.FAILED));
        environment.getJobListeners().get(0).onJobSubmitted(jobClient, null);
        environment
                .getJobListeners()
                .get(0)
                .onJobExecuted(null, new IllegalStateException("job failed"));

        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START), recordedEventTypes());
        registeredHook(streamGraph).onFailed(new JobID(), new IllegalStateException("job failed"));
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.FAIL), recordedEventTypes());
    }

    @Test
    void attachedHookDoesNotCompleteACanceledJob() throws Exception {
        StreamExecutionEnvironment environment = environmentWithOneSink();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME);
        Assertions.assertNotNull(streamGraph);
        environment.getJobListeners().get(0).onJobSubmitted(null, null);
        environment
                .getJobListeners()
                .get(0)
                .onJobExecuted(null, new IllegalStateException("job canceled"));

        registeredHook(streamGraph).onCanceled(new JobID());
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        Assertions.assertEquals(
                Arrays.asList(LineageEventType.START, LineageEventType.ABORT),
                recordedEventTypes());
    }

    private static void assertMixedSinkCompleteOmitsJobWideTotals(boolean lineageFirst)
            throws Exception {
        Config lineage =
                ConfigFactory.parseString(
                        "plugin_name = paimon, catalog_name = test, database = dw, table = orders");
        Config console = ConfigFactory.parseString("plugin_name = Console");
        List<LineageDataset> datasets =
                FlinkExecution.collectLineageDatasets(
                        lineageFirst
                                ? Arrays.asList(lineage, console)
                                : Arrays.asList(console, lineage),
                        "sink");
        Assertions.assertEquals(1, datasets.size());

        StreamExecutionEnvironment environment = environmentWithOneSink();
        StreamGraph streamGraph = register(environment, RecordingLineageBackend.NAME, datasets);
        Assertions.assertNotNull(streamGraph);
        environment.getJobListeners().get(0).onJobSubmitted(null, null);
        environment.getJobListeners().get(0).onJobExecuted(attachedResult(6L, 24L), null);
        Assertions.assertEquals(
                Collections.singletonList(LineageEventType.START), recordedEventTypes());

        registeredHook(streamGraph).onFinished(new JobID());
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(5000));
        LineageEvent complete = onlyComplete();
        Assertions.assertNull(
                complete.outputs().get(0).outputStatistics(),
                "orders must not inherit the 6-row / 24-byte job total");
    }

    private static void assertRuntimeMixedSinkOmitsJobWideTotals(boolean lineageFirst)
            throws Exception {
        StreamExecutionEnvironment environment = cliEnvironment("local", true);
        if (lineageFirst) {
            environment.fromElements(1, 2, 3).addSink(new CountingSink()).name("orders");
            environment.fromElements(1, 2, 3).addSink(new CountingSink()).name("console");
        } else {
            environment.fromElements(1, 2, 3).addSink(new CountingSink()).name("console");
            environment.fromElements(1, 2, 3).addSink(new CountingSink()).name("orders");
        }
        StreamGraph streamGraph =
                register(
                        environment,
                        RecordingLineageBackend.NAME,
                        Collections.singletonList(LineageDataset.of("mysql://db", "orders")));
        Assertions.assertNotNull(streamGraph);
        Assertions.assertNull(executeLikeFlinkExecution(environment, streamGraph));
        Assertions.assertTrue(LineageJobStatusHook.awaitPendingEmissions(10000));
        LineageEvent complete = onlyComplete();
        Assertions.assertNull(
                complete.outputs().get(0).outputStatistics(),
                "orders must not inherit the mixed-sink job totals");
    }

    /** Writes three 4-byte rows so one sink contributes 3 / 12 and two sinks contribute 6 / 24. */
    private static final class CountingSink extends RichSinkFunction<Integer> {
        private final IntCounter rows = new IntCounter();
        private final IntCounter bytes = new IntCounter();

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            getRuntimeContext().addAccumulator(MetricNames.SINK_WRITE_COUNT, rows);
            getRuntimeContext().addAccumulator(MetricNames.SINK_WRITE_BYTES, bytes);
        }

        @Override
        public void invoke(Integer value, SinkFunction.Context context) {
            rows.add(1);
            bytes.add(4);
        }
    }

    private static JobExecutionResult attachedResult(long rows, long bytes) {
        Map<String, OptionalFailure<Object>> counters = new HashMap<>();
        counters.put(MetricNames.SINK_WRITE_COUNT, OptionalFailure.of((Object) rows));
        counters.put(MetricNames.SINK_WRITE_BYTES, OptionalFailure.of((Object) bytes));
        return new JobExecutionResult(new JobID(), 1L, counters);
    }

    private static LineageEvent onlyComplete() {
        LineageEvent complete = null;
        int count = 0;
        for (LineageEvent event : RecordingLineageBackend.EVENTS) {
            if (event.eventType() == LineageEventType.COMPLETE) {
                complete = event;
                count++;
            }
        }
        Assertions.assertEquals(1, count);
        Assertions.assertNotNull(complete);
        return complete;
    }

    private static List<LineageEventType> recordedEventTypes() {
        List<LineageEventType> types = new ArrayList<>();
        for (LineageEvent event : RecordingLineageBackend.EVENTS) {
            types.add(event.eventType());
        }
        return types;
    }

    private static StreamGraph register(StreamExecutionEnvironment environment) {
        return register(environment, LineageConfig.DEFAULT_TRANSPORT);
    }

    private static StreamGraph register(StreamExecutionEnvironment environment, String transport) {
        return register(
                environment,
                transport,
                Collections.singletonList(LineageDataset.of("mysql://db", "warehouse.orders")));
    }

    private static StreamGraph register(
            StreamExecutionEnvironment environment,
            String transport,
            List<LineageDataset> outputs) {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put(LineageConfig.ENABLED, true);
        options.put(LineageConfig.TRANSPORT, transport);
        options.put(LineageConfig.URL, "http://127.0.0.1:1");
        options.put(LineageConfig.TIMEOUT_MS, 100);
        options.put(LineageConfig.RETRY_TIMES, 0);
        LineageConfig config =
                FlinkLineageSupport.resolveConfig(
                        options,
                        Collections.<String, Object>emptyMap(),
                        Collections.<String, Object>emptyMap());
        return FlinkLineageSupport.register(
                environment,
                config,
                new JobContext(),
                Collections.<LineageDataset>emptyList(),
                outputs,
                "lineage-test");
    }

    private static JobStatusHook registeredHook(StreamGraph streamGraph) {
        List<JobStatusHook> hooks = streamGraph.getJobStatusHooks();
        Assertions.assertEquals(1, hooks.size());
        return hooks.get(0);
    }
}
