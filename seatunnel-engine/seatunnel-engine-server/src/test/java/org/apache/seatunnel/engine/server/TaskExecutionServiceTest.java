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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.MetricValue;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceEnumeratorMetrics;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceReaderMetrics;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.config.SourceConfig;
import org.apache.seatunnel.engine.server.dag.physical.flow.PhysicalExecutionFlow;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.BlockTask;
import org.apache.seatunnel.engine.server.execution.ExceptionTestTask;
import org.apache.seatunnel.engine.server.execution.FixedCallTestTimeTask;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.StopTimeTestTask;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TestTask;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressEnvelope;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressOwner;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressReportSource;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.flow.SinkFlowLifeCycle;
import org.apache.seatunnel.engine.server.task.operation.CdcProgressReportBatch;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.CollectCdcEnumeratorProgressOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.NonNull;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Collections.emptySet;
import static org.apache.seatunnel.engine.server.execution.ExecutionState.CANCELED;
import static org.apache.seatunnel.engine.server.execution.ExecutionState.FAILED;
import static org.apache.seatunnel.engine.server.execution.ExecutionState.FINISHED;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TaskExecutionServiceTest extends AbstractSeaTunnelServerTest {

    static FlakeIdGenerator FLAKE_ID_GENERATOR;

    /**
     * Watchdog of the sink registration tests: generous on a loaded runner, and about half the time
     * that the registration retries take, so a wait that runs them out still fails.
     */
    private static final Duration REGISTRATION_WATCHDOG =
            Duration.ofMillis(
                    (long) Constant.OPERATION_RETRY_TIME * Constant.OPERATION_RETRY_SLEEP / 2);

    long taskRunTime = 2000;
    long jobId = 10001;
    int pipeLineId = 100001;

    @BeforeAll
    public void before() {
        super.before();
        FLAKE_ID_GENERATOR = instance.getFlakeIdGenerator("test");
    }

    private PassiveCompletableFuture<TaskExecutionState> deployLocalTask(
            TaskExecutionService taskExecutionService, @NonNull TaskGroup taskGroup) {
        Long taskId = taskGroup.getTasks().iterator().next().getTaskID();
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(taskId, Thread.currentThread().getContextClassLoader());
        return taskExecutionService.deployLocalTask(
                FLAKE_ID_GENERATOR.newId(),
                taskGroup,
                classLoaders,
                new ConcurrentHashMap<>(),
                () -> {},
                failure -> {});
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testRealSourceTaskCdcProviderThroughInitRestoreAndOpen(boolean restore, boolean cdc)
            throws Exception {
        SeaTunnelSource source = Mockito.mock(SeaTunnelSource.class);
        SourceReader reader = Mockito.mock(SourceReader.class);
        SourceReaderMetrics report =
                new SourceReaderMetrics(
                        "SNAPSHOT",
                        "snapshot-1",
                        MetricValue.unavailable(),
                        1L,
                        null,
                        java.util.Collections.singletonMap("connector", "test"));
        if (cdc) {
            Mockito.doReturn(report).when(reader).getReaderMetrics();
        }
        Mockito.when(source.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        DefaultSerializer<SourceSplit> splitSerializer = new DefaultSerializer<>();
        Mockito.when(source.getSplitSerializer()).thenReturn(splitSerializer);
        SourceSplit restoredSplit = () -> "restored-split";
        Mockito.when(source.getProducedCatalogTables())
                .thenThrow(UnsupportedOperationException.class);
        Mockito.when(source.getProducedType())
                .thenReturn(
                        new SeaTunnelRowType(
                                new String[] {"id"}, new BasicType[] {BasicType.INT_TYPE}));
        SourceAction action = new SourceAction<>(41L, "source", source, emptySet(), emptySet());
        PhysicalExecutionFlow<SourceAction, SourceConfig> flow =
                new PhysicalExecutionFlow<>(action);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 0);
        SourceConfig config = new SourceConfig();
        config.setEnumeratorTask(new TaskLocation(new TaskGroupLocation(1L, 1, 2L), 2L, 0));
        flow.setConfig(config);
        SourceSeaTunnelTask task =
                new SourceSeaTunnelTask<>(1L, location, 0, flow, Collections.emptyMap());
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        TaskExecutionService service = Mockito.mock(TaskExecutionService.class);
        Mockito.when(service.getSeaTunnelConfig())
                .thenReturn(server.getTaskExecutionService().getSeaTunnelConfig());
        Mockito.when(context.getTaskExecutionService()).thenReturn(service);
        Mockito.when(context.getOrCreateMetricsContext(location))
                .thenReturn(new SeaTunnelMetricsContext());
        Address address = Address.createUnresolvedAddress("localhost", 5701);
        InvocationFuture future = Mockito.mock(InvocationFuture.class);
        Mockito.when(future.get()).thenReturn(address);
        Mockito.when(context.sendToMaster(Mockito.any())).thenReturn(future);
        Mockito.when(context.sendToMember(Mockito.any(), Mockito.eq(address))).thenReturn(future);
        task.setTaskExecutionContext(context);
        Mockito.when(source.createReader(Mockito.any()))
                .thenAnswer(
                        invocation -> {
                            Assertions.assertNull(task.getCdcProgressReport());
                            return reader;
                        });
        Assertions.assertNull(task.getCdcProgressReport());
        task.init();
        try {
            // Reader creation occurs during init, unlike the enumerator's restore/open publication.
            Assertions.assertSame(cdc ? report : null, task.getCdcProgressReport());
            Mockito.verify(reader, Mockito.never()).open();
            task.restoreState(
                    restore
                            ? Collections.singletonList(
                                    new ActionSubtaskState(
                                            ActionStateKey.of(action),
                                            0,
                                            Collections.singletonList(
                                                    splitSerializer.serialize(restoredSplit))))
                            : Collections.emptyList());
            Mockito.verify(context, Mockito.times(restore ? 1 : 0))
                    .sendToMember(Mockito.isA(RestoredSplitOperation.class), Mockito.eq(address));
            task.call(); // INIT -> WAITING_RESTORE
            task.call(); // Opens the actual SourceFlowLifeCycle after restore has completed.
            Mockito.verify(source).createReader(Mockito.any());
            InOrder opening = Mockito.inOrder(context, reader);
            if (restore) {
                opening.verify(context)
                        .sendToMember(
                                Mockito.isA(RestoredSplitOperation.class), Mockito.eq(address));
            }
            opening.verify(reader).open();
            opening.verify(context)
                    .sendToMember(Mockito.isA(SourceRegisterOperation.class), Mockito.eq(address));
            Assertions.assertSame(cdc ? report : null, task.getCdcProgressReport());
            Assertions.assertEquals(41L, task.getCdcProgressSourceVertexId());
        } finally {
            task.close();
        }
        Mockito.verify(reader).close();
    }

    @Test
    public void testCoordinatorCollectsAndCleansEnumeratorProgress() throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation =
                new TaskGroupLocation(jobId, pipeLineId, FLAKE_ID_GENERATOR.newId());
        TaskLocation taskLocation = new TaskLocation(groupLocation, 0, 0);
        AtomicBoolean stop = new AtomicBoolean(false);
        TestEnumeratorProgressTask task = new TestEnumeratorProgressTask(taskLocation, stop, 41L);
        TaskGroupDefaultImpl taskGroup =
                new TaskGroupDefaultImpl(
                        groupLocation, "test-enumerator-progress", Collections.singletonList(task));
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(task.getTaskID(), Thread.currentThread().getContextClassLoader());
        CompletableFuture<TaskExecutionState> taskFuture =
                taskExecutionService.deployLocalTask(
                        7L,
                        taskGroup,
                        classLoaders,
                        new ConcurrentHashMap<>(),
                        () -> {},
                        failure -> {});

        server.getCdcProgressService().registerPipeline(new PipelineLocation(jobId, pipeLineId));
        try {
            List<CdcProgressEnvelope<?>> reports =
                    taskExecutionService.collectEnumeratorCdcProgress(
                            Collections.singletonList(groupLocation));
            Assertions.assertEquals(1, reports.size());
            Assertions.assertEquals(CdcProgressOwner.ENUMERATOR, reports.get(0).getOwner());
            Assertions.assertEquals(7L, reports.get(0).getExecutionAttemptId());
            Assertions.assertEquals(41L, reports.get(0).getSourceVertexId());

            CdcProgressReportBatch batch =
                    (CdcProgressReportBatch)
                            nodeEngine
                                    .getOperationService()
                                    .createInvocationBuilder(
                                            SeaTunnelServer.SERVICE_NAME,
                                            new CollectCdcEnumeratorProgressOperation(
                                                    Collections.singletonList(groupLocation)),
                                            nodeEngine.getThisAddress())
                                    .invoke()
                                    .get();
            server.getCdcProgressService().updateReports(batch.getReports());
            Assertions.assertNotNull(
                    server.getCdcProgressService()
                            .getEnumeratorReport(
                                    jobId, pipeLineId, task.getCdcProgressSourceVertexId()));

            stop.set(true);
            await().atMost(10, TimeUnit.SECONDS).until(taskFuture::isDone);
            Assertions.assertTrue(
                    taskExecutionService
                            .collectEnumeratorCdcProgress(Collections.singletonList(groupLocation))
                            .isEmpty());

            server.removeMetrics(new PipelineLocation(jobId, pipeLineId));
            Assertions.assertNotNull(
                    server.getCdcProgressService()
                            .getEnumeratorReport(
                                    jobId, pipeLineId, task.getCdcProgressSourceVertexId()));
            server.getCdcProgressService().removePipeline(new PipelineLocation(jobId, pipeLineId));
            Assertions.assertNull(
                    server.getCdcProgressService()
                            .getEnumeratorReport(
                                    jobId, pipeLineId, task.getCdcProgressSourceVertexId()));
        } finally {
            stop.set(true);
            taskExecutionService.cancelTaskGroup(groupLocation);
            server.getCdcProgressService().removePipeline(new PipelineLocation(jobId, pipeLineId));
        }
    }

    /**
     * A task can fail or be cancelled while another blocking worker has not yet been scheduled.
     * Cleanup must let that worker release the startup latch so deployment and the final result
     * both return.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBlockingDeploymentCompletesAfterEarlyFailureOrCancellation(
            boolean cancelDuringStartup) throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ExecutorService originalExecutor = getField(service, "executorService");
        CountDownLatch failFirstTask = new CountDownLatch(1);
        CountDownLatch firstTaskClosed = new CountDownLatch(1);
        CountDownLatch startSecondWorker = new CountDownLatch(1);
        CountDownLatch workersSubmitted = new CountDownLatch(2);
        AtomicInteger workerNumber = new AtomicInteger();
        AtomicReference<Thread> deploymentThread = new AtomicReference<>();
        ExecutorService workers =
                new ThreadPoolExecutor(
                        0,
                        Integer.MAX_VALUE,
                        60L,
                        TimeUnit.SECONDS,
                        new SynchronousQueue<>(),
                        runnable -> {
                            int number = workerNumber.incrementAndGet();
                            Thread thread =
                                    new Thread(
                                            () -> {
                                                try {
                                                    if (number == 2) {
                                                        startSecondWorker.await();
                                                    }
                                                    runnable.run();
                                                } catch (InterruptedException e) {
                                                    Thread.currentThread().interrupt();
                                                }
                                            },
                                            "delayed-blocking-worker-" + number);
                            thread.setDaemon(true);
                            return thread;
                        }) {
                    @Override
                    public void execute(Runnable command) {
                        super.execute(command);
                        workersSubmitted.countDown();
                    }
                };
        ExecutorService deployer = Executors.newSingleThreadExecutor();
        TaskGroupLocation location = newTaskGroupLocation();
        String failureMessage = "Source permission denied during initialization";
        Task failingTask =
                new TestTask(new AtomicBoolean(true), 0, false) {
                    @Override
                    public void init() throws Exception {
                        failFirstTask.await();
                        throw new IllegalStateException(failureMessage);
                    }

                    @Override
                    public void close() {
                        firstTaskClosed.countDown();
                    }
                };
        Task delayedTask = new TestTask(new AtomicBoolean(true), 0, false);
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location,
                        "early-startup-failure",
                        Lists.newArrayList(failingTask, delayedTask));
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        for (Task task : group.getTasks()) {
            classLoaders.put(task.getTaskID(), Thread.currentThread().getContextClassLoader());
        }

        ReflectionUtils.setField(service, "executorService", workers);
        Future<PassiveCompletableFuture<TaskExecutionState>> deployment = null;
        try {
            Future<PassiveCompletableFuture<TaskExecutionState>> submittedDeployment =
                    deployer.submit(
                            () -> {
                                deploymentThread.set(Thread.currentThread());
                                return service.deployLocalTask(
                                        FLAKE_ID_GENERATOR.newId(),
                                        group,
                                        classLoaders,
                                        new ConcurrentHashMap<>(),
                                        () -> {},
                                        failure -> {});
                            });
            deployment = submittedDeployment;
            assertTrue(workersSubmitted.await(10, TimeUnit.SECONDS));
            // Both executor submissions have returned, so an unfinished deployment can only
            // be waiting for the delayed worker's startup signal, not submitting a worker.
            await().atMost(10, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                Thread thread = deploymentThread.get();
                                return !submittedDeployment.isDone()
                                        && thread.getState() == Thread.State.WAITING;
                            });
            if (cancelDuringStartup) {
                service.cancelTaskGroup(location);
            } else {
                failFirstTask.countDown();
                assertTrue(firstTaskClosed.await(10, TimeUnit.SECONDS));
            }
            startSecondWorker.countDown();

            TaskExecutionState result =
                    deployment.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
            assertEquals(cancelDuringStartup ? CANCELED : FAILED, result.getExecutionState());
            if (!cancelDuringStartup) {
                assertTrue(result.getThrowableMsg().contains(failureMessage));
            }
        } finally {
            failFirstTask.countDown();
            startSecondWorker.countDown();
            if (deployment != null) {
                deployment.cancel(true);
            }
            service.cancelTaskGroup(location);
            workers.shutdownNow();
            deployer.shutdownNow();
            workers.awaitTermination(10, TimeUnit.SECONDS);
            deployer.awaitTermination(10, TimeUnit.SECONDS);
            ReflectionUtils.setField(service, "executorService", originalExecutor);
        }
    }

    @Test
    public void testCancel() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        long sleepTime = 300;

        AtomicBoolean stop = new AtomicBoolean(false);
        TestTask testTask1 = new TestTask(stop, sleepTime, true);
        TestTask testTask2 = new TestTask(stop, sleepTime, false);

        TaskGroupDefaultImpl ts =
                new TaskGroupDefaultImpl(
                        new TaskGroupLocation(jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                        "ts",
                        Lists.newArrayList(testTask1, testTask2));
        CompletableFuture<TaskExecutionState> completableFuture =
                deployLocalTask(taskExecutionService, ts);

        taskExecutionService.cancelTaskGroup(ts.getTaskGroupLocation());

        await().atMost(sleepTime + 10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> assertEquals(CANCELED, completableFuture.get().getExecutionState()));
    }

    private static final class TestEnumeratorProgressTask
            implements Task, CdcProgressReportSource<SourceEnumeratorMetrics> {

        private static final long serialVersionUID = 1L;

        private final TaskLocation taskLocation;
        private final AtomicBoolean stop;
        private final long sourceVertexId;
        private final AtomicLong sequence = new AtomicLong();

        private TestEnumeratorProgressTask(
                TaskLocation taskLocation, AtomicBoolean stop, long sourceVertexId) {
            this.taskLocation = taskLocation;
            this.stop = stop;
            this.sourceVertexId = sourceVertexId;
        }

        @NonNull @Override
        public ProgressState call() {
            return stop.get() ? ProgressState.DONE : ProgressState.NO_PROGRESS;
        }

        @NonNull @Override
        public Long getTaskID() {
            return taskLocation.getTaskID();
        }

        @Override
        public CdcProgressOwner getCdcProgressOwner() {
            return CdcProgressOwner.ENUMERATOR;
        }

        @Override
        public SourceEnumeratorMetrics getCdcProgressReport() {
            return new SourceEnumeratorMetrics(
                    "ASSIGNING",
                    MetricValue.exact(0),
                    MetricValue.exact(1),
                    MetricValue.exact(1),
                    MetricValue.exact(0),
                    MetricValue.exact(0),
                    java.util.Collections.singletonMap("connector", "Test-CDC"));
        }

        @Override
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        @Override
        public long getCdcProgressSourceVertexId() {
            return sourceVertexId;
        }

        @Override
        public long nextCdcProgressSequence() {
            return sequence.incrementAndGet();
        }
    }

    @Test
    public void testCancelBlockTask() throws InterruptedException {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        BlockTask testTask1 = new BlockTask();
        BlockTask testTask2 = new BlockTask();

        TaskGroupDefaultImpl ts =
                new TaskGroupDefaultImpl(
                        new TaskGroupLocation(jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                        "ts",
                        Lists.newArrayList(testTask1, testTask2));
        CompletableFuture<TaskExecutionState> completableFuture =
                deployLocalTask(taskExecutionService, ts);

        Thread.sleep(5000);

        taskExecutionService.cancelTaskGroup(ts.getTaskGroupLocation());

        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> assertEquals(CANCELED, completableFuture.get().getExecutionState()));
    }

    @Test
    public void testFinish() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        long sleepTime = 300;

        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicBoolean futureMark = new AtomicBoolean(false);
        TestTask testTask1 = new TestTask(stop, sleepTime, true);
        TestTask testTask2 = new TestTask(stop, sleepTime, false);

        final CompletableFuture<TaskExecutionState> completableFuture =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "ts",
                                Lists.newArrayList(testTask1, testTask2)));
        final CompletableFuture<TaskExecutionState> completionCallback =
                completableFuture.whenComplete((unused, throwable) -> futureMark.set(true));
        stop.set(true);

        await().atMost(sleepTime + 10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertEquals(FINISHED, completionCallback.get().getExecutionState());
                        });
        assertTrue(futureMark.get());
    }

    @Test
    public void testClassloaderSplit() throws IOException {
        File console = File.createTempFile("console", ".jar");
        File fake = File.createTempFile("fake", ".jar");
        String consoleFile = console.toURI().toURL().toString();
        String fakeFile = fake.toURI().toURL().toString();

        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        long sleepTime = 300;

        AtomicBoolean stop = new AtomicBoolean(false);
        TestTask testTask1 = new TestTask(stop, sleepTime, true);
        TestTask testTask2 = new TestTask(stop, sleepTime, false);

        long jobId = System.currentTimeMillis();

        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupImmutableInformation taskGroupImmutableInformation =
                new TaskGroupImmutableInformation(
                        jobId,
                        FLAKE_ID_GENERATOR.newId(),
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        location,
                        "testClassloaderSplit",
                        Arrays.asList(
                                nodeEngine.getSerializationService().toData(testTask1),
                                nodeEngine.getSerializationService().toData(testTask2)),
                        Arrays.asList(
                                Collections.singleton(new URL(fakeFile)),
                                Collections.singleton(new URL(consoleFile))),
                        Arrays.asList(emptySet(), emptySet()));

        Data data = nodeEngine.getSerializationService().toData(taskGroupImmutableInformation);

        final TaskDeployState taskDeployState = taskExecutionService.deployTask(data);

        Assertions.assertEquals(
                TaskDeployState.success(taskGroupImmutableInformation.getExecutionId()),
                taskDeployState);

        TaskGroupContext taskGroupContext =
                taskExecutionService.getActiveExecutionContext(location);
        Assertions.assertIterableEquals(
                Collections.singleton(new URL(fakeFile)),
                taskGroupContext.getJars().get(testTask1.getTaskID()));
        Assertions.assertIterableEquals(
                Collections.singleton(new URL(consoleFile)),
                taskGroupContext.getJars().get(testTask2.getTaskID()));

        Assertions.assertIterableEquals(
                Collections.singletonList(new URL(fakeFile)),
                Arrays.asList(
                        ((URLClassLoader) taskGroupContext.getClassLoader(testTask1.getTaskID()))
                                .getURLs()));
        Assertions.assertIterableEquals(
                Collections.singletonList(new URL(consoleFile)),
                Arrays.asList(
                        ((URLClassLoader) taskGroupContext.getClassLoader(testTask2.getTaskID()))
                                .getURLs()));

        taskExecutionService.cancelTaskGroup(location);

        fake.delete();
        console.delete();
    }

    /**
     * Verifies that a partially constructed task group does not retain classloader references when
     * a later task cannot be deserialized.
     */
    @Test
    public void testDeployTaskReleasesClassLoadersWhenDeserializationFails() throws IOException {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();

        File testJar = File.createTempFile("failed-deployment", ".jar");
        testJar.deleteOnExit();
        URL testJarUrl = testJar.toURI().toURL();
        Set<URL> testJars = Collections.singleton(testJarUrl);
        long testJobId = System.currentTimeMillis();
        TestTask validTask = new TestTask(new AtomicBoolean(false), 300, true);
        TaskGroupImmutableInformation taskGroupImmutableInformation =
                new TaskGroupImmutableInformation(
                        testJobId,
                        FLAKE_ID_GENERATOR.newId(),
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        new TaskGroupLocation(testJobId, 1, 1),
                        "testDeployTaskReleasesClassLoadersWhenDeserializationFails",
                        Arrays.asList(
                                nodeEngine.getSerializationService().toData(validTask),
                                nodeEngine.getSerializationService().toData("not a task")),
                        Arrays.asList(testJars, testJars),
                        Arrays.asList(emptySet(), emptySet()));

        TaskDeployState taskDeployState =
                taskExecutionService.deployTask(taskGroupImmutableInformation);

        Assertions.assertFalse(taskDeployState.isSuccess());
        Assertions.assertThrows(
                TaskGroupContextNotFoundException.class,
                () ->
                        taskExecutionService.getActiveExecutionContext(
                                taskGroupImmutableInformation.getTaskGroupLocation()));
        Assertions.assertTrue(
                classLoaderService.queryClassLoaderById(testJobId, testJars).isPresent());
        Assertions.assertEquals(
                0, classLoaderService.queryClassLoaderReferenceCount(testJobId, testJars));
        testJar.delete();
    }

    /**
     * Verifies that a failure before context publication releases the acquired classloader and is
     * still reported to the master.
     */
    @Test
    public void testDeployTaskHandlesFailureBeforeContextPublication() throws IOException {
        TaskExecutionService taskExecutionService = Mockito.spy(server.getTaskExecutionService());
        Mockito.doNothing()
                .when(taskExecutionService)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();

        File testJar = File.createTempFile("failed-context-publication", ".jar");
        testJar.deleteOnExit();
        URL testJarUrl = testJar.toURI().toURL();
        Set<URL> testJars = Collections.singleton(testJarUrl);
        long testJobId = System.currentTimeMillis();
        TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
        Task task = new ContextInitializationFailureTask();
        TaskGroupImmutableInformation taskGroupImmutableInformation =
                new TaskGroupImmutableInformation(
                        testJobId,
                        FLAKE_ID_GENERATOR.newId(),
                        TaskGroupType.DEFAULT,
                        location,
                        "testDeployTaskHandlesFailureBeforeContextPublication",
                        Collections.singletonList(
                                nodeEngine.getSerializationService().toData(task)),
                        Collections.singletonList(testJars),
                        Collections.singletonList(emptySet()));

        TaskDeployState taskDeployState =
                taskExecutionService.deployTask(taskGroupImmutableInformation);

        Assertions.assertEquals(TaskDeployState.success(), taskDeployState);
        Assertions.assertThrows(
                TaskGroupContextNotFoundException.class,
                () -> taskExecutionService.getActiveExecutionContext(location));
        Assertions.assertTrue(
                classLoaderService.queryClassLoaderById(testJobId, testJars).isPresent());
        Assertions.assertEquals(
                0, classLoaderService.queryClassLoaderReferenceCount(testJobId, testJars));
        Mockito.verify(taskExecutionService, Mockito.timeout(5000))
                .notifyTaskStatusToMaster(
                        Mockito.eq(location),
                        Mockito.argThat(state -> state.getExecutionState() == FAILED));
        testJar.delete();
    }

    /** Test task execution time is the same as the timer timeout */
    @Test
    public void testCriticalCallTime() throws InterruptedException {
        AtomicBoolean stopMark = new AtomicBoolean(false);
        CopyOnWriteArrayList<Long> stopTime = new CopyOnWriteArrayList<>();

        int count = 100;

        // Must be the same as the timer timeout
        int callTime = 50;

        // Create tasks with critical delays
        List<Task> criticalTask = buildStopTestTask(callTime, count, stopMark, stopTime);

        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        CompletableFuture<TaskExecutionState> taskCts =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "t1",
                                Lists.newArrayList(criticalTask)));

        // Run it for a while
        Thread.sleep(taskRunTime);

        // stop task
        stopMark.set(true);

        // Check all task ends right
        await().atMost(count * callTime, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertEquals(FINISHED, taskCts.get().getExecutionState()));

        // Check that each Task is only Done once
        assertEquals(count, stopTime.size());
    }

    @Test
    public void testThrowException() throws InterruptedException {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        AtomicBoolean stopMark = new AtomicBoolean(false);

        long t1Sleep = 100;
        long t2Sleep = 50;

        long lowLagSleep = 50;
        long highLagSleep = 300;

        List<Throwable> t1throwable = new ArrayList<>();
        ExceptionTestTask t1 = new ExceptionTestTask(t1Sleep, "t1", t1throwable);

        List<Throwable> t2throwable = new ArrayList<>();
        ExceptionTestTask t2 = new ExceptionTestTask(t2Sleep, "t2", t2throwable);

        // Create low lat tasks
        List<Task> lowLagTask =
                buildFixedTestTask(lowLagSleep, 10, stopMark, new CopyOnWriteArrayList<>());

        // Create high lat tasks
        List<Task> highLagTask =
                buildFixedTestTask(highLagSleep, 5, stopMark, new CopyOnWriteArrayList<>());

        List<Task> tasks = new ArrayList<>();
        tasks.addAll(highLagTask);
        tasks.addAll(lowLagTask);
        Collections.shuffle(tasks);

        CompletableFuture<TaskExecutionState> taskCts =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "ts",
                                Lists.newArrayList(tasks)));

        CompletableFuture<TaskExecutionState> t1c =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "t1",
                                Lists.newArrayList(t1)));

        CompletableFuture<TaskExecutionState> t2c =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                new TaskGroupLocation(
                                        jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                                "t2",
                                Lists.newArrayList(t2)));

        Thread.sleep(taskRunTime);

        t1throwable.add(new IOException());
        t2throwable.add(new IOException());

        await().atMost(t1Sleep + t2Sleep + 1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertEquals(FAILED, t1c.get().getExecutionState());
                            assertEquals(FAILED, t2c.get().getExecutionState());
                        });

        stopMark.set(true);

        await().atMost(lowLagSleep * 10 + highLagSleep + 1000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertEquals(FINISHED, taskCts.get().getExecutionState()));
    }

    @RepeatedTest(2)
    public void testDelay() throws InterruptedException {

        long lowLagSleep = 10;
        long highLagSleep = 300;

        AtomicBoolean stopMark = new AtomicBoolean(false);

        CopyOnWriteArrayList<Long> lowLagList = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<Long> highLagList = new CopyOnWriteArrayList<>();

        // Create low lat tasks
        List<Task> lowLagTask = buildFixedTestTask(lowLagSleep, 10, stopMark, lowLagList);

        // Create high lat tasks
        List<Task> highLagTask = buildFixedTestTask(highLagSleep, 5, stopMark, highLagList);

        List<Task> tasks = new ArrayList<>();
        tasks.addAll(highLagTask);
        tasks.addAll(lowLagTask);
        Collections.shuffle(tasks);

        TaskGroupDefaultImpl taskGroup =
                new TaskGroupDefaultImpl(
                        new TaskGroupLocation(jobId, pipeLineId, FLAKE_ID_GENERATOR.newId()),
                        "ts",
                        Lists.newArrayList(tasks));

        LOGGER.info("task size is : " + taskGroup.getTasks().size());

        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        CompletableFuture<TaskExecutionState> completableFuture =
                deployLocalTask(taskExecutionService, taskGroup);

        // stop tasks
        Thread.sleep(taskRunTime);
        stopMark.set(true);

        // Check all task ends right
        await().atMost(lowLagSleep * 100 + highLagSleep * 50, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> assertEquals(FINISHED, completableFuture.get().getExecutionState()));

        // Computation Delay
        double lowAvg = lowLagList.stream().mapToLong(x -> x).average().getAsDouble();
        double highAvg = highLagList.stream().mapToLong(x -> x).average().getAsDouble();

        assertTrue(lowAvg < highLagSleep * 5);

        LOGGER.info("lowAvg : " + lowAvg);
        LOGGER.info("highAvg : " + highAvg);
    }

    /**
     * Verifies that {@link TaskExecutionService#deployTask(Data)} is idempotent when the
     * TaskGroupLocation is already present in {@code executionContexts} (task actively running).
     *
     * <p>During master failover, the new master restores job state from the IMap and calls {@code
     * deployTask()} for every task group it finds in RUNNING or DEPLOYING state. Those task groups
     * may still be executing on the worker. Before this fix a second {@code deployTask()} call for
     * the same location threw {@code RuntimeException("TaskGroupLocation: ... already exists")},
     * causing the job to enter an infinite FAILED/restore loop. After this fix the call returns
     * {@link TaskDeployState#success(long)} without interrupting the running task, allowing the
     * master to reconnect normally.
     */
    @Test
    public void testDeployTaskIdempotentWhenAlreadyRunning() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();

        AtomicBoolean stop = new AtomicBoolean(false);
        TestTask testTask1 = new TestTask(stop, 500, true);
        TestTask testTask2 = new TestTask(stop, 500, false);

        long testJobId = System.currentTimeMillis();
        TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);

        TaskGroupImmutableInformation info =
                new TaskGroupImmutableInformation(
                        testJobId,
                        FLAKE_ID_GENERATOR.newId(),
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        location,
                        "idempotency-test",
                        Arrays.asList(
                                nodeEngine.getSerializationService().toData(testTask1),
                                nodeEngine.getSerializationService().toData(testTask2)),
                        Arrays.asList(emptySet(), emptySet()),
                        Arrays.asList(emptySet(), emptySet()));

        Data data = nodeEngine.getSerializationService().toData(info);

        // First deploy — must succeed normally.
        TaskDeployState firstResult = taskExecutionService.deployTask(data);
        long runningId = info.getExecutionId();
        assertTrue(firstResult.isSuccess());
        Assertions.assertNotNull(taskExecutionService.getActiveExecutionContext(location));

        // Second deploy while task is still active — simulates master-failover re-deploy.
        // Before this fix this threw RuntimeException("TaskGroupLocation: ... already exists").
        assertEquals(firstResult, taskExecutionService.deployTask(data));

        // A new master creates a fresh deployment ID even when the worker keeps the old task.
        info.setExecutionId(FLAKE_ID_GENERATOR.newId());
        Data retry = nodeEngine.getSerializationService().toData(info);
        TaskDeployState secondResult = taskExecutionService.deployTask(retry);
        assertEquals(TaskDeployState.success(runningId), secondResult);
        assertEquals(TaskDeployState.success(runningId), firstResult);
        assertEquals(
                runningId,
                taskExecutionService.getActiveExecutionContext(location).getExecutionId());

        stop.set(true);
        taskExecutionService.cancelTaskGroup(location);
    }

    @Test
    public void testStaleTaskDoneCleansOnlyOwnedGenerationResources() throws Exception {
        assertStaleGenerationCleanup(false);
    }

    @Test
    public void testStaleCancellationCleansOnlyOwnedGenerationResources() throws Exception {
        assertStaleGenerationCleanup(true);
    }

    private void assertStaleGenerationCleanup(boolean cancel) throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task oldTask = new TestTask(new AtomicBoolean(true), 0, true);
        TaskGroup oldTaskGroup =
                new TaskGroupDefaultImpl(location, "old-generation", Lists.newArrayList(oldTask));
        Task newTask = new TestTask(new AtomicBoolean(true), 0, true);
        TaskGroup newTaskGroup =
                new TaskGroupDefaultImpl(location, "new-generation", Lists.newArrayList(newTask));
        // The shared service can still be cleaning up deployments from another test.
        long oldExecutionId = FLAKE_ID_GENERATOR.newId();
        long newExecutionId = FLAKE_ID_GENERATOR.newId();
        TaskGroupContext oldContext = newTaskGroupContext(oldExecutionId, oldTaskGroup);
        TaskGroupContext newContext = newTaskGroupContext(newExecutionId, newTaskGroup);
        CompletableFuture<Void> oldCancellationFuture = Mockito.spy(new CompletableFuture<>());
        CompletableFuture<Void> newCancellationFuture = new CompletableFuture<>();
        CompletableFuture<TaskExecutionState> oldResultFuture = new CompletableFuture<>();
        TaskExecutionService.TaskGroupExecutionTracker oldTracker =
                taskExecutionService
                .new TaskGroupExecutionTracker(oldCancellationFuture, oldContext, oldResultFuture);

        CompletableFuture<?> oldAsyncFuture = new CompletableFuture<>();
        CompletableFuture<?> newAsyncFuture = new CompletableFuture<>();
        Map<String, CompletableFuture<?>> oldAsyncFutures = new ConcurrentHashMap<>();
        Map<String, CompletableFuture<?>> newAsyncFutures = new ConcurrentHashMap<>();
        oldAsyncFutures.put("old-generation-async", oldAsyncFuture);
        newAsyncFutures.put("new-generation-async", newAsyncFuture);
        TaskLocation oldTaskLocation = new TaskLocation(location, oldTask.getTaskID(), 0);
        TaskLocation newTaskLocation =
                new TaskLocation(
                        location, newTaskGroup.getTasks().iterator().next().getTaskID(), 0);
        ScheduledFuture<?> oldTimerFlushFuture = newPendingScheduledFuture();
        ScheduledFuture<?> newTimerFlushFuture = newPendingScheduledFuture();
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> oldTimerFlushFutures =
                new ConcurrentHashMap<>();
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> newTimerFlushFutures =
                new ConcurrentHashMap<>();
        oldTimerFlushFutures.put(oldTaskLocation, oldTimerFlushFuture);
        newTimerFlushFutures.put(newTaskLocation, newTimerFlushFuture);

        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> finishedExecutionContexts =
                getField(taskExecutionService, "finishedExecutionContexts");
        ConcurrentMap<TaskGroupContext, CompletableFuture<Void>> cancellationFutures =
                getField(taskExecutionService, "cancellationFutures");
        ConcurrentMap<TaskGroupContext, Map<String, CompletableFuture<?>>> asyncFutures =
                getField(taskExecutionService, "taskAsyncFunctionFuture");
        ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
        executionContexts.put(location, cancel ? oldContext : newContext);
        cancellationFutures.put(oldContext, oldCancellationFuture);
        cancellationFutures.put(newContext, newCancellationFuture);
        asyncFutures.put(oldContext, oldAsyncFutures);
        asyncFutures.put(newContext, newAsyncFutures);
        timerFlushFutures.put(oldContext, oldTimerFlushFutures);
        timerFlushFutures.put(newContext, newTimerFlushFutures);

        try {
            // A previous fixture used ID 1: its late cleanup must not own this fixture's timers.
            Task previousTask = new TestTask(new AtomicBoolean(true), 0, true);
            TaskGroup previousGroup =
                    new TaskGroupDefaultImpl(
                            newTaskGroupLocation(),
                            "previous-test",
                            Lists.newArrayList(previousTask));
            TaskGroupContext previousContext = newTaskGroupContext(1L, previousGroup);
            TaskExecutionService.TaskGroupExecutionTracker previousTracker =
                    taskExecutionService
                    .new TaskGroupExecutionTracker(
                            new CompletableFuture<>(), previousContext, new CompletableFuture<>());
            previousTracker.taskDone(previousTask);
            Mockito.verify(oldTimerFlushFuture, Mockito.never()).cancel(false);
            if (cancel) {
                // Publish the replacement after cancelTaskGroup captures the old future.
                Mockito.doAnswer(
                                invocation -> {
                                    executionContexts.put(location, newContext);
                                    return invocation.callRealMethod();
                                })
                        .when(oldCancellationFuture)
                        .cancel(false);
                taskExecutionService.cancelTaskGroup(location);
                Assertions.assertTrue(oldCancellationFuture.isCancelled());
                Assertions.assertFalse(oldResultFuture.isDone());
            } else {
                oldTracker.taskDone(oldTask);
            }

            Assertions.assertSame(newContext, executionContexts.get(location));
            Assertions.assertFalse(finishedExecutionContexts.containsKey(location));
            assertEquals(oldExecutionId, oldContext.getExecutionId());
            assertEquals(newExecutionId, newContext.getExecutionId());
            if (cancel) {
                Assertions.assertNotNull(oldContext.getClassLoaders());
                Assertions.assertSame(oldCancellationFuture, cancellationFutures.get(oldContext));
            } else {
                Assertions.assertNull(oldContext.getClassLoaders());
                Assertions.assertFalse(cancellationFutures.containsKey(oldContext));
            }
            Assertions.assertNotNull(newContext.getClassLoaders());
            Assertions.assertTrue(oldAsyncFuture.isCancelled());
            Mockito.verify(oldTimerFlushFuture).cancel(false);
            Assertions.assertFalse(newCancellationFuture.isDone());
            Assertions.assertSame(newCancellationFuture, cancellationFutures.get(newContext));
            Assertions.assertFalse(newAsyncFuture.isCancelled());
            Mockito.verify(newTimerFlushFuture, Mockito.never()).cancel(false);
            if (cancel) {
                oldTracker.taskDone(oldTask);
            }
            Assertions.assertSame(newContext, executionContexts.get(location));
            assertEquals(cancel ? CANCELED : FINISHED, oldResultFuture.get().getExecutionState());
        } finally {
            executionContexts.remove(location);
            cancellationFutures.remove(oldContext);
            cancellationFutures.remove(newContext);
            asyncFutures.remove(oldContext);
            asyncFutures.remove(newContext);
            timerFlushFutures.remove(oldContext);
            timerFlushFutures.remove(newContext);
            oldAsyncFuture.cancel(true);
            newAsyncFuture.cancel(true);
        }
    }

    @Test
    public void testTaskGroupContextEqualityUsesExecutionId() {
        TaskGroup taskGroup =
                new TaskGroupDefaultImpl(
                        newTaskGroupLocation(), "same-fields", Collections.emptyList());
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
        TaskGroupContext first = new TaskGroupContext(1L, taskGroup, classLoaders, jars);
        TaskGroupContext sameExecution = new TaskGroupContext(1L, taskGroup, classLoaders, jars);
        // Long.hashCode(1L) and Long.hashCode(1L << 32) are both 1. Different executions must
        // remain distinct even when their hash codes collide.
        TaskGroupContext differentExecution =
                new TaskGroupContext(1L << 32, taskGroup, classLoaders, jars);
        Map<TaskGroupContext, String> contexts = new ConcurrentHashMap<>();
        contexts.put(first, "first");
        contexts.put(sameExecution, "same-execution");
        contexts.put(differentExecution, "different-execution");

        assertEquals(first, sameExecution);
        assertEquals(first.hashCode(), sameExecution.hashCode());
        Assertions.assertNotEquals(first, differentExecution);
        assertEquals(first.hashCode(), differentExecution.hashCode());
        assertEquals(2, contexts.size());
        assertEquals("same-execution", contexts.get(first));
        assertEquals("different-execution", contexts.get(differentExecution));
    }

    @Test
    public void testStaleFailedTaskDoneCleansOnlyOwnedGenerationResources() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task oldTask1 = new TestTask(new AtomicBoolean(true), 0, true);
        Task oldTask2 = new TestTask(new AtomicBoolean(true), 0, true);
        TaskGroup oldTaskGroup =
                new TaskGroupDefaultImpl(
                        location, "old-generation", Lists.newArrayList(oldTask1, oldTask2));
        TaskGroup newTaskGroup =
                new TaskGroupDefaultImpl(
                        location,
                        "new-generation",
                        Lists.newArrayList(new TestTask(new AtomicBoolean(true), 0, true)));
        TaskGroupContext oldContext = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), oldTaskGroup);
        TaskGroupContext newContext = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), newTaskGroup);
        CompletableFuture<Void> oldCancellationFuture = new CompletableFuture<>();
        CompletableFuture<TaskExecutionState> oldResultFuture = new CompletableFuture<>();
        TaskExecutionService.TaskGroupExecutionTracker oldTracker =
                taskExecutionService
                .new TaskGroupExecutionTracker(oldCancellationFuture, oldContext, oldResultFuture);

        CompletableFuture<?> oldAsyncFuture = new CompletableFuture<>();
        CompletableFuture<?> newAsyncFuture = new CompletableFuture<>();
        Map<String, CompletableFuture<?>> oldAsyncFutures = new ConcurrentHashMap<>();
        Map<String, CompletableFuture<?>> newAsyncFutures = new ConcurrentHashMap<>();
        oldAsyncFutures.put("old-generation-async", oldAsyncFuture);
        newAsyncFutures.put("new-generation-async", newAsyncFuture);
        ScheduledFuture<?> oldTimerFlushFuture = newPendingScheduledFuture();
        ScheduledFuture<?> newTimerFlushFuture = newPendingScheduledFuture();
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> oldTimerFlushFutures =
                new ConcurrentHashMap<>();
        ConcurrentMap<TaskLocation, ScheduledFuture<?>> newTimerFlushFutures =
                new ConcurrentHashMap<>();
        oldTimerFlushFutures.put(
                new TaskLocation(location, oldTask1.getTaskID(), 0), oldTimerFlushFuture);
        newTimerFlushFutures.put(
                new TaskLocation(
                        location, newTaskGroup.getTasks().iterator().next().getTaskID(), 0),
                newTimerFlushFuture);

        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupContext, Map<String, CompletableFuture<?>>> asyncFutures =
                getField(taskExecutionService, "taskAsyncFunctionFuture");
        ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
        executionContexts.put(location, newContext);
        asyncFutures.put(oldContext, oldAsyncFutures);
        asyncFutures.put(newContext, newAsyncFutures);
        timerFlushFutures.put(oldContext, oldTimerFlushFutures);
        timerFlushFutures.put(newContext, newTimerFlushFutures);

        try {
            oldTracker.exception(new RuntimeException("stale generation task failed"));
            oldTracker.taskDone(oldTask1);

            Assertions.assertSame(newContext, executionContexts.get(location));
            Assertions.assertTrue(oldAsyncFuture.isCancelled());
            Mockito.verify(oldTimerFlushFuture).cancel(false);
            Assertions.assertFalse(newAsyncFuture.isCancelled());
            Mockito.verify(newTimerFlushFuture, Mockito.never()).cancel(false);
            Assertions.assertFalse(oldResultFuture.isDone());
        } finally {
            executionContexts.remove(location);
            oldTracker.taskDone(oldTask2);
            asyncFutures.remove(newContext);
            timerFlushFutures.remove(newContext);
            newAsyncFuture.cancel(true);
        }
    }

    public List<Task> buildFixedTestTask(
            long callTime, long count, AtomicBoolean stopMart, CopyOnWriteArrayList<Long> lagList) {
        List<Task> taskQueue = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            taskQueue.add(
                    new FixedCallTestTimeTask(callTime, callTime + "t" + i, stopMart, lagList));
        }
        return taskQueue;
    }

    /**
     * A writer that registers after the committer's task group has ended, for example while the job
     * is being cancelled, gets an error at once instead of after the retries run out.
     */
    @Test
    public void testSinkRegisterFailsAtOnceWhenCommitterTaskGroupEnded() throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskLocation committer = deployAndFinishCommitterTaskGroup(taskExecutionService);
        TaskLocation writer = new TaskLocation(newTaskGroupLocation(), 1L, 0);
        TaskExecutionService lookups = Mockito.spy(taskExecutionService);
        try {
            SeaTunnelEngineException e =
                    Assertions.assertTimeoutPreemptively(
                            REGISTRATION_WATCHDOG,
                            () ->
                                    Assertions.assertThrows(
                                            SeaTunnelEngineException.class,
                                            () ->
                                                    newSinkRegisterOperation(
                                                                    writer, committer, lookups)
                                                            .runInternal()));

            Assertions.assertTrue(
                    e.getMessage().contains("task group has already ended"), e.getMessage());
            // One lookup and no retry.
            Mockito.verify(lookups, Mockito.times(1)).getTask(committer);
        } finally {
            taskExecutionService.notifyCleanTaskGroupContext(committer.getTaskGroupLocation());
        }
    }

    /**
     * A pipeline restore cleans the ended committer's context and deploys the committer again at
     * the same location. A restored writer that registers in between keeps retrying and registers
     * with the new committer once it is active.
     */
    @Test
    public void testSinkRegisterWaitsForCommitterRedeployedByRestore() throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskLocation committer = deployAndFinishCommitterTaskGroup(taskExecutionService);
        TaskGroupLocation location = committer.getTaskGroupLocation();
        TaskLocation writer = new TaskLocation(newTaskGroupLocation(), 1L, 0);
        // What SubPlan.prepareRestorePipeline does through JobMaster before it deploys again.
        NodeEngineUtil.sendOperationToMemberNode(
                        nodeEngine,
                        new CleanTaskGroupContextOperation(location),
                        nodeEngine.getThisAddress())
                .get(10, TimeUnit.SECONDS);
        Assertions.assertFalse(taskExecutionService.isTaskGroupEnded(location));

        SinkAggregatedCommitterTask<?, ?> restoredCommitter =
                Mockito.mock(SinkAggregatedCommitterTask.class);
        Mockito.when(restoredCommitter.getTaskID()).thenReturn(committer.getTaskID());
        TaskGroupContext restoredContext =
                newTaskGroupContext(
                        FLAKE_ID_GENERATOR.newId(),
                        new TaskGroupDefaultImpl(
                                location,
                                "restored-committer",
                                Lists.newArrayList(restoredCommitter)));
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        TaskExecutionService lookups = Mockito.spy(taskExecutionService);
        // The first lookup and one retry.
        CountDownLatch failedLookups = new CountDownLatch(2);
        Mockito.doAnswer(
                        invocation -> {
                            try {
                                return invocation.callRealMethod();
                            } catch (TaskGroupContextNotFoundException e) {
                                failedLookups.countDown();
                                throw e;
                            }
                        })
                .when(lookups)
                .getTask(committer);
        SinkRegisterOperation operation = newSinkRegisterOperation(writer, committer, lookups);
        try {
            Future<Void> registration =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    operation.runInternal();
                                } catch (Exception e) {
                                    throw new CompletionException(e);
                                }
                            });
            Assertions.assertTrue(
                    failedLookups.await(REGISTRATION_WATCHDOG.toMillis(), TimeUnit.MILLISECONDS),
                    "the registration did not retry the lookup");
            Assertions.assertFalse(registration.isDone());

            executionContexts.put(location, restoredContext);
            registration.get(REGISTRATION_WATCHDOG.toMillis(), TimeUnit.MILLISECONDS);

            Mockito.verify(restoredCommitter)
                    .receivedWriterRegister(writer, nodeEngine.getThisAddress());
        } finally {
            executionContexts.remove(location, restoredContext);
        }
    }

    /**
     * A writer waiting for its registration returns when its task thread is interrupted, so a
     * cancel does not have to wait for the remote registration to finish.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testSinkRegisterWaitReturnsWhenWriterThreadIsInterrupted() throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        // Never deployed: the registration keeps retrying.
        TaskLocation committer = new TaskLocation(newTaskGroupLocation(), 1L, 0);
        TaskLocation writer = new TaskLocation(newTaskGroupLocation(), 2L, 0);

        InvocationFuture<Object> committerAddress = Mockito.mock(InvocationFuture.class);
        Mockito.when(committerAddress.get()).thenReturn(nodeEngine.getThisAddress());
        TaskExecutionContext context = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(context.sendToMaster(Mockito.any())).thenReturn(committerAddress);
        AtomicReference<InvocationFuture<Object>> registration = new AtomicReference<>();
        Mockito.when(context.sendToMember(Mockito.any(), Mockito.any()))
                .thenAnswer(
                        invocation -> {
                            InvocationFuture<Object> future =
                                    NodeEngineUtil.sendOperationToMemberNode(
                                            nodeEngine,
                                            invocation.getArgument(0),
                                            invocation.getArgument(1));
                            registration.set(future);
                            return future;
                        });
        SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(task.getExecutionContext()).thenReturn(context);
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink =
                Mockito.mock(SeaTunnelSink.class);
        Mockito.when(sink.getWriteCatalogTable()).thenReturn(Optional.empty());
        SinkFlowLifeCycle<SeaTunnelRow, String, String, String> flow =
                new SinkFlowLifeCycle<>(
                        new SinkAction<>(
                                7L, "sink", sink, Collections.emptySet(), Collections.emptySet()),
                        writer,
                        0,
                        task,
                        committer,
                        true,
                        new CompletableFuture<>(),
                        new SeaTunnelMetricsContext());

        AtomicReference<Throwable> openResult = new AtomicReference<>();
        CountDownLatch opened = new CountDownLatch(1);
        Thread writerThread =
                new Thread(
                        () -> {
                            try {
                                flow.open();
                            } catch (Throwable t) {
                                openResult.set(t);
                            } finally {
                                opened.countDown();
                            }
                        },
                        "sink-register-interrupt-test");
        TaskGroupLocation location = committer.getTaskGroupLocation();
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> finishedExecutionContexts =
                getField(taskExecutionService, "finishedExecutionContexts");
        try {
            writerThread.start();
            await().atMost(10, TimeUnit.SECONDS).until(() -> registration.get() != null);
            Assertions.assertFalse(opened.await(500, TimeUnit.MILLISECONDS));

            writerThread.interrupt();

            Assertions.assertTrue(
                    opened.await(REGISTRATION_WATCHDOG.toMillis(), TimeUnit.MILLISECONDS),
                    "open() kept waiting after the interrupt");
            Assertions.assertInstanceOf(InterruptedException.class, openResult.get());
        } finally {
            // End the committer location so the retrying registration stops at its next attempt.
            finishedExecutionContexts.put(
                    location,
                    newTaskGroupContext(
                            FLAKE_ID_GENERATOR.newId(),
                            new TaskGroupDefaultImpl(location, "ended", Lists.newArrayList())));
            writerThread.interrupt();
            writerThread.join(10_000);
            // Best effort and without assertions, so that a failure above is the one reported.
            InvocationFuture<Object> pending = registration.get();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (pending != null && !pending.isDone() && System.nanoTime() < deadline) {
                Thread.sleep(100);
            }
            taskExecutionService.notifyCleanTaskGroupContext(location);
        }
    }

    /** Deploys a task group on this node, waits until it has finished and returns a task in it. */
    private TaskLocation deployAndFinishCommitterTaskGroup(
            TaskExecutionService taskExecutionService) {
        TaskGroupLocation location = newTaskGroupLocation();
        TestTask committerTask = new TestTask(new AtomicBoolean(true), 0, false);
        PassiveCompletableFuture<TaskExecutionState> result =
                deployLocalTask(
                        taskExecutionService,
                        new TaskGroupDefaultImpl(
                                location, "committer", Lists.newArrayList(committerTask)));
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            assertEquals(FINISHED, result.get().getExecutionState());
                            assertTrue(taskExecutionService.isTaskGroupEnded(location));
                        });
        return new TaskLocation(location, committerTask.getTaskID(), 0);
    }

    /**
     * Creates a registration from this node's address that runs on the calling thread and looks the
     * committer up in {@code lookups}.
     */
    private SinkRegisterOperation newSinkRegisterOperation(
            TaskLocation writer, TaskLocation committer, TaskExecutionService lookups) {
        SeaTunnelServer service = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(service.getTaskExecutionService()).thenReturn(lookups);
        SinkRegisterOperation operation = new SinkRegisterOperation(writer, committer);
        operation.setService(service);
        OperationAccessor.setCallerAddress(operation, nodeEngine.getThisAddress());
        return operation;
    }

    private TaskGroupLocation newTaskGroupLocation() {
        return new TaskGroupLocation(
                System.currentTimeMillis(), pipeLineId, FLAKE_ID_GENERATOR.newId());
    }

    private static TaskGroupContext newTaskGroupContext(long executionId, TaskGroup taskGroup) {
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
        taskGroup
                .getTasks()
                .forEach(
                        task -> {
                            classLoaders.put(
                                    task.getTaskID(),
                                    Thread.currentThread().getContextClassLoader());
                            jars.put(task.getTaskID(), Collections.emptyList());
                        });
        return new TaskGroupContext(executionId, taskGroup, classLoaders, jars);
    }

    private static ScheduledFuture<?> newPendingScheduledFuture() {
        ScheduledFuture<?> future = Mockito.mock(ScheduledFuture.class);
        Mockito.when(future.isDone()).thenReturn(false);
        return future;
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object target, String fieldName) {
        return (T)
                ReflectionUtils.getField(target, fieldName)
                        .orElseThrow(
                                () ->
                                        new AssertionError(
                                                "Field " + fieldName + " not found on " + target));
    }

    public List<Task> buildStopTestTask(
            long callTime,
            long count,
            AtomicBoolean stopMart,
            CopyOnWriteArrayList<Long> stopList) {
        List<Task> taskQueue = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            taskQueue.add(new StopTimeTestTask(callTime, stopList, stopMart));
        }
        return taskQueue;
    }

    @Test
    public void testRegisterTimerFlushRejectsNonPositiveInterval() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 200L);
        TaskLocation taskLocation = new TaskLocation(groupLocation, 1L, 1);

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, 0L));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, -1L));
    }

    @Test
    public void testRegisterAndCloseTimerFlushTask() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 201L);
        TaskLocation taskLocation = new TaskLocation(groupLocation, 1L, 1);
        TaskGroupContext context = installTestContext(taskExecutionService, groupLocation);

        try {
            ScheduledFuture<?> future =
                    taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, 1_000L);
            Assertions.assertNotNull(future);
            Assertions.assertFalse(future.isCancelled());

            taskExecutionService.closeTimerFlushTask(taskLocation);
            Assertions.assertTrue(future.isCancelled());

            // Closing the last timer must not detach the deployment-level bucket. The owning
            // tracker is the only component allowed to remove that bucket during final cleanup.
            ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                    timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
            Assertions.assertTrue(timerFlushFutures.containsKey(context));
            Assertions.assertTrue(timerFlushFutures.get(context).isEmpty());

            // closing again is idempotent
            Assertions.assertDoesNotThrow(
                    () -> taskExecutionService.closeTimerFlushTask(taskLocation));
        } finally {
            removeTestContext(taskExecutionService, groupLocation, context);
        }
    }

    @Test
    public void testReRegisterTimerFlushCancelsPreviousFuture() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 202L);
        TaskLocation taskLocation = new TaskLocation(groupLocation, 1L, 1);
        TaskGroupContext context = installTestContext(taskExecutionService, groupLocation);

        try {
            ScheduledFuture<?> first =
                    taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, 1_000L);
            ScheduledFuture<?> second =
                    taskExecutionService.registerTimerFlushTask(taskLocation, () -> {}, 2_000L);

            Assertions.assertNotSame(first, second);
            Assertions.assertTrue(
                    first.isCancelled(), "previous future must be cancelled on re-register");
            Assertions.assertFalse(second.isCancelled(), "new future must remain active");

            taskExecutionService.closeTimerFlushTask(taskLocation);
        } finally {
            removeTestContext(taskExecutionService, groupLocation, context);
        }
    }

    @Test
    public void testCloseTimerFlushOnUnknownLocationIsNoop() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 203L);
        TaskLocation unknown = new TaskLocation(groupLocation, 1L, 99);

        Assertions.assertDoesNotThrow(() -> taskExecutionService.closeTimerFlushTask(unknown));
    }

    private static TaskGroupContext installTestContext(
            TaskExecutionService taskExecutionService, TaskGroupLocation location) {
        TaskGroup taskGroup =
                new TaskGroupDefaultImpl(location, "timer-test", Collections.emptyList());
        TaskGroupContext context =
                new TaskGroupContext(
                        FLAKE_ID_GENERATOR.newId(),
                        taskGroup,
                        new ConcurrentHashMap<>(),
                        new ConcurrentHashMap<>());
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
        timerFlushFutures.put(context, new ConcurrentHashMap<>());
        executionContexts.put(location, context);
        return context;
    }

    private static void removeTestContext(
            TaskExecutionService taskExecutionService,
            TaskGroupLocation location,
            TaskGroupContext context) {
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupContext, ConcurrentMap<TaskLocation, ScheduledFuture<?>>>
                timerFlushFutures = getField(taskExecutionService, "timerFlushFutures");
        executionContexts.remove(location, context);
        timerFlushFutures.remove(context);
    }

    private static class ContextInitializationFailureTask implements Task {

        @Override
        public void setTaskExecutionContext(TaskExecutionContext taskExecutionContext) {
            throw new IllegalStateException("context initialization failed");
        }

        @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @Override
        public Long getTaskID() {
            return 1L;
        }
    }
}
