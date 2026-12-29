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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.QueueType;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointBarrierTriggerOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.PlanUtils;
import org.apache.seatunnel.engine.server.exception.JobProcessBusyException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskServices;
import org.apache.seatunnel.engine.server.execution.TestTask;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.context.SeaTunnelSplitEnumeratorContext;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.CloseRequestOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkPrepareCommitOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceEnumeratorEventOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceReaderEventOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.platform.commons.support.ReflectionSupport;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.HazelcastOverloadException;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.map.IMap;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import com.sun.management.OperatingSystemMXBean;
import oshi.hardware.GlobalMemory;

import java.io.IOException;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static java.util.Collections.emptySet;
import static org.apache.seatunnel.api.common.metrics.MetricNames.SINK_WRITE_COUNT;
import static org.apache.seatunnel.api.common.metrics.MetricNames.SOURCE_RECEIVED_COUNT;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deterministic regressions for per-job worker JVM lifecycle, checkpoint callback retention,
 * attempt-guarded status updates, non-blocking startup, IPC backpressure, and final worker metrics.
 */
class JobProcessLifecycleRegressionTest extends AbstractSeaTunnelServerTest {

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig config = super.loadSeaTunnelConfig();
        // Long backup interval ensures batch jobs finish well before any periodic report tick.
        config.getEngineConfig().setJobMetricsBackupInterval(60);
        return config;
    }

    /** Writer task whose fallback close() pauses on a cross-process counter barrier. */
    public static final class BarrierCloseTask extends TestTask {
        private final long taskId;
        private final String logPath;
        private transient TaskExecutionContext context;
        private final long jobId;
        private final boolean failOnCall;

        public BarrierCloseTask(long jobId, long taskId, Path logPath) {
            this(jobId, taskId, logPath, false);
        }

        private BarrierCloseTask(long jobId, long taskId, Path logPath, boolean failOnCall) {
            super(new AtomicBoolean(false), 50, false);
            this.taskId = taskId;
            this.logPath = logPath.toString();
            this.jobId = jobId;
            this.failOnCall = failOnCall;
        }

        @Override
        public ProgressState call() {
            if (failOnCall) {
                throw new IllegalStateException("Injected cooperative writer failure");
            }
            return super.call();
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            this.context = context;
        }

        @Override
        public void close() throws IOException {
            // Signal parent that close() started and block until parent releases the barrier.
            context.errorCounters()
                    .addAndGet(probeKey(jobId, "close-entered"), ProcessHandle.current().pid());
            Files.writeString(
                    Path.of(logPath),
                    "old-close-committed\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        }
    }

    /** Simple blocking task that reports its child PID once initialized and runs until canceled. */
    public static final class PidReportingTask extends TestTask {
        private final long taskId;
        private final String counterKey;

        public PidReportingTask(long taskId, String counterKey) {
            super(new AtomicBoolean(false), 50, false);
            this.taskId = taskId;
            this.counterKey = counterKey;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            context.errorCounters().addAndGet(counterKey, ProcessHandle.current().pid());
        }
    }

    /** Task that completes cleanly (FINISHED) and records late notifyCheckpointComplete calls. */
    public static final class IdleFinishingTask extends TestTask {
        private final long taskId;
        private transient TaskExecutionContext context;

        private final long jobId;

        public IdleFinishingTask(long jobId, long taskId) {
            super(new AtomicBoolean(true), 0, false);
            this.jobId = jobId;
            this.taskId = taskId;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            this.context = context;
        }

        @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            context.errorCounters().addAndGet(probeKey(jobId, "cp-" + checkpointId), 1L);
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    @Timeout(40)
    void startupFailureReapsChildAndUnblocksBothGroups(boolean registered, boolean cancelSibling)
            throws Exception {
        long job = 74004L;
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        AtomicReference<Process> child = new AtomicReference<>();
        JobProcessManager.LaunchHook hook =
                new JobProcessManager.LaunchHook() {
                    @Override
                    public void beforeLaunch(long id) throws IOException {
                        started.countDown();
                        try {
                            if (!proceed.await(15, TimeUnit.SECONDS)) {
                                throw new IOException("second group did not join");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                    }

                    @Override
                    public void afterLaunch(Process process) throws IOException {
                        child.set(process);
                        if (!registered) {
                            throw new IOException("injected assembly failure");
                        }
                    }

                    @Override
                    public void beforeReaderStart(Process process) {
                        throw new IllegalStateException("injected reader failure");
                    }
                };
        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        var pool = Executors.newFixedThreadPool(2);
        try (JobProcessManager manager =
                new JobProcessManager(
                        owner,
                        config,
                        Mockito.mock(EngineStateStores.class),
                        CompletableFuture.EXECUTOR,
                        null,
                        hook)) {
            TaskGroupLocation a = new TaskGroupLocation(job, 1, 1L);
            TaskGroupLocation b = new TaskGroupLocation(job, 1, 2L);
            var first = singleTaskInfo(job, 1L, a, new IdleFinishingTask(job, 1L));
            var second = singleTaskInfo(job, 2L, b, new IdleFinishingTask(job, 2L));
            Future<TaskDeployState> left = pool.submit(() -> manager.deploy(first, null));
            assertTrue(started.await(10, TimeUnit.SECONDS));
            Future<TaskDeployState> right = pool.submit(() -> manager.deploy(second, null));
            await().atMost(10, TimeUnit.SECONDS).until(() -> manager.active(b));
            assertFalse(manager.reserve(job + 1, "too-early"));
            if (cancelSibling) {
                manager.cancel(b);
            }
            proceed.countDown();
            for (Future<TaskDeployState> future : List.of(left, right)) {
                TaskDeployState result = future.get(10, TimeUnit.SECONDS);
                assertFalse(result.isSuccess());
                assertTrue(
                        result.getThrowableMsg()
                                .contains(registered ? "injected reader" : "injected assembly"),
                        result.getThrowableMsg());
            }
            assertTrue(child.get().waitFor(5, TimeUnit.SECONDS));
            await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> manager.reserve(job + 1, "replacement"));
            assertFalse(manager.active(a));
            assertFalse(manager.active(b));
            if (cancelSibling) {
                Mockito.verify(owner, Mockito.timeout(5000))
                        .notifyTaskStatusToMaster(
                                Mockito.eq(b),
                                Mockito.argThat(
                                        state ->
                                                state.getExecutionState() == ExecutionState.CANCELED
                                                        && Long.valueOf(2L)
                                                                .equals(state.getExecutionId())));
            }
            Mockito.verify(owner, Mockito.times(cancelSibling ? 1 : 0))
                    .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
        } finally {
            proceed.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void inboundOperationsUseOnlyTaskServices() throws Exception {
        TaskLocation loc = new TaskLocation(new TaskGroupLocation(75001L, 1, 1L), 1L, 0);
        CheckpointBarrier barrier =
                new CheckpointBarrier(
                        1L, 1L, CheckpointType.CHECKPOINT_TYPE, new HashSet<>(), new HashSet<>());
        Map<TracingOperation, Class<? extends Task>> cases = new LinkedHashMap<>();
        cases.put(new CheckpointBarrierTriggerOperation(barrier, loc), AbstractTask.class);
        cases.put(new CheckpointEndOperation(loc, 1L, true), AbstractTask.class);
        cases.put(new CheckpointFinishedOperation(loc, 1L, true), AbstractTask.class);
        cases.put(new NotifyTaskRestoreOperation(loc, List.of()), AbstractTask.class);
        cases.put(new NotifyTaskStartOperation(loc), AbstractTask.class);
        cases.put(new BarrierFlowOperation(barrier, loc), AbstractTask.class);
        cases.put(new CloseRequestOperation(loc), SourceSeaTunnelTask.class);
        cases.put(new AssignSplitOperation<>(loc, List.of()), SourceSeaTunnelTask.class);
        cases.put(new RequestSplitOperation(loc, loc), SourceSplitEnumeratorTask.class);
        cases.put(new RestoredSplitOperation(loc, List.of(), 0), SourceSplitEnumeratorTask.class);
        cases.put(
                new SourceEnumeratorEventOperation(loc, loc, new TestEvent()),
                SourceSeaTunnelTask.class);
        cases.put(new SourceNoMoreElementOperation(loc, loc), SourceSplitEnumeratorTask.class);
        cases.put(
                new SourceReaderEventOperation(loc, loc, new TestEvent()),
                SourceSplitEnumeratorTask.class);
        cases.put(new SourceRegisterOperation(loc, loc), SourceSplitEnumeratorTask.class);
        cases.put(new SinkRegisterOperation(loc, loc), SinkAggregatedCommitterTask.class);
        cases.put(
                new SinkPrepareCommitOperation<>(barrier, loc, null),
                SinkAggregatedCommitterTask.class);

        // New worker targets must provide a fixture, including inherited targets. An empty
        // deserialization constructor cannot distinguish a master operation from an unset target.
        Set<Class<?>> discovered = new HashSet<>();
        for (Class<?> type :
                ReflectionSupport.findAllClassesInClasspathRoot(
                        TracingOperation.class
                                .getProtectionDomain()
                                .getCodeSource()
                                .getLocation()
                                .toURI(),
                        c ->
                                TracingOperation.class.isAssignableFrom(c)
                                        && !Modifier.isAbstract(c.getModifiers()),
                        name -> name.startsWith("org.apache.seatunnel.engine.server."))) {
            Class<?> base = type;
            while (base != TracingOperation.class) {
                try {
                    base.getDeclaredMethod("workerTarget");
                    if (base != CheckpointErrorReportOperation.class) {
                        discovered.add(type);
                    }
                    break;
                } catch (NoSuchMethodException inherited) {
                    base = base.getSuperclass();
                }
            }
        }
        assertFalse(
                new CheckpointErrorReportOperation(loc, new IOException())
                        .targetsJob(loc.getJobId()));
        assertEquals(
                cases.keySet().stream()
                        .map(Object::getClass)
                        .collect(java.util.stream.Collectors.toSet()),
                discovered);
        for (var fixture : cases.entrySet()) {
            for (Class<? extends TaskServices> type :
                    List.of(TaskServices.class, SeaTunnelServer.class)) {
                verifyInboundOperation(loc, fixture.getKey(), fixture.getValue(), type);
            }
        }
    }

    private static final class TestEvent implements SourceEvent {}

    private void verifyInboundOperation(
            TaskLocation loc,
            TracingOperation original,
            Class<? extends Task> target,
            Class<? extends TaskServices> type)
            throws Exception {
        var serializer = nodeEngine.getSerializationService();
        TracingOperation operation = serializer.toObject(serializer.toData(original));
        assertEquals(original.getClass(), operation.getClass());
        assertTrue(operation.targetsJob(loc.getJobId()));
        assertFalse(operation.targetsJob(loc.getJobId() + 1));
        TaskServices services = Mockito.mock(type);
        TaskExecutionService tasks =
                Mockito.mock(TaskExecutionService.class, Mockito.RETURNS_DEEP_STUBS);
        Task task = Mockito.mock(target, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(services.getTaskExecutionService()).thenReturn(tasks);
        Mockito.doReturn(task).when(tasks).getTask(loc);
        var context = tasks.getExecutionContext(loc.getTaskGroupLocation());
        Mockito.doReturn(context).when(tasks).getActiveExecutionContext(loc.getTaskGroupLocation());
        var group = context.getTaskGroup();
        Mockito.doReturn(task).when(group).getTask(loc.getTaskID());
        Mockito.doReturn(getClass().getClassLoader())
                .when(context)
                .getClassLoader(Mockito.anyLong());
        operation.setService(services);
        operation.run();
        Mockito.verify(services, Mockito.atLeastOnce()).getTaskExecutionService();
        AssertionError failure = new AssertionError("service unavailable");
        Mockito.doThrow(failure).when(services).getTaskExecutionService();
        assertEquals(failure, assertThrows(AssertionError.class, operation::run));
    }

    @Test
    void masterRequestsMustTargetTheirOwnJob() {
        long job = 71117L;
        TaskLocation loc = new TaskLocation(new TaskGroupLocation(job, 1, 1L), 1L, 0);
        for (Operation request :
                List.<Operation>of(
                        new TaskAcknowledgeOperation(loc, null, List.of()),
                        new TaskReportStatusOperation(loc, null),
                        new CheckpointErrorReportOperation(loc, new IOException("test error")),
                        new TriggerSchemaChangeAfterCheckpointOperation(loc),
                        new TriggerSchemaChangeBeforeCheckpointOperation(loc),
                        new GetTaskGroupAddressOperation(loc),
                        new CloseIdleReaderOperation(job, loc),
                        new LastCheckpointNotifyOperation(job, loc))) {
            assertTrue(JobProcessManager.permitsMasterOperation(request, job));
            assertFalse(JobProcessManager.permitsMasterOperation(request, job + 1));
        }
        assertFalse(
                JobProcessManager.permitsMasterOperation(
                        new CloseIdleReaderOperation(job + 1, loc), job));
        assertFalse(
                JobProcessManager.permitsMasterOperation(
                        new LastCheckpointNotifyOperation(job + 1, loc), job));
        assertFalse(
                JobProcessManager.permitsMasterOperation(
                        new CheckpointFinishedOperation(loc, 1L, true), job));
    }

    private static String probeKey(long jobId, String name) {
        return "v1:" + jobId + ":1:1:" + name + ":total";
    }

    @Test
    void processMayOnlyUseItsOwnCounterScope() throws Exception {
        long job = 71117L;
        TaskGroupLocation group = new TaskGroupLocation(job, 1, 1L);
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        String otherKey = probeKey(711171L, "other");
        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        CompletableFuture<TaskExecutionState> terminal = new CompletableFuture<>();
        Mockito.doAnswer(
                        call -> {
                            terminal.complete(call.getArgument(1));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.eq(group), Mockito.any());
        try (JobProcessManager manager =
                new JobProcessManager(owner, config, stores, CompletableFuture.EXECUTOR, null)) {
            // Counter access happens on the task thread after deployment is accepted.
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job, 1L, group, new PidReportingTask(1L, otherKey)))
                            .isSuccess());
            TaskExecutionState state = terminal.get(15, TimeUnit.SECONDS);
            assertEquals(ExecutionState.FAILED, state.getExecutionState());
            assertTrue(state.getThrowableMsg().contains("Invalid counter owner"));
            Mockito.verify(stores.errorHandlerCounterStore(), Mockito.never())
                    .addAndGet(Mockito.eq(otherKey), Mockito.anyLong());
        }
    }

    @Test
    void releasedLocalSlotFencesAnUnresponsiveChild(@TempDir Path temp) throws Exception {
        long job = 71113L;
        TaskGroupLocation group = new TaskGroupLocation(job, 1, 1L);
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CompletableFuture<Long> closing = new CompletableFuture<>();
        CountDownLatch unblock = new CountDownLatch(1);
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(
                                        Mockito.eq(probeKey(job, "close-entered")),
                                        Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            closing.complete(call.getArgument(1));
                            unblock.await(20, TimeUnit.SECONDS);
                            return 1L;
                        });
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        stores,
                        CompletableFuture.EXECUTOR,
                        null)) {
            assertTrue(manager.reserve(job, "allocated"));
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job,
                                            1L,
                                            group,
                                            new BarrierCloseTask(job, 1L, temp.resolve("commit"))),
                                    "allocated")
                            .isSuccess());
            // Replaying the same deployment is safe. A replacement must not be told that
            // the original task is already running on its behalf.
            TaskGroupImmutableInformation replay =
                    singleTaskInfo(
                            job, 1L, group, new BarrierCloseTask(job, 1L, temp.resolve("commit")));
            assertTrue(manager.deploy(replay, "allocated").isSuccess());
            assertTrue(manager.reserve(job, "replacement"));
            assertFalse(manager.deploy(replay, "replacement").isSuccess());
            TaskGroupImmutableInformation replacement =
                    singleTaskInfo(
                            job, 2L, group, new BarrierCloseTask(job, 1L, temp.resolve("commit")));
            assertFalse(manager.deploy(replacement, "allocated").isSuccess());
            assertFalse(manager.deploy(replacement, "replacement").isSuccess());
            manager.cancel(group);
            ProcessHandle child = ProcessHandle.of(closing.get(10, TimeUnit.SECONDS)).orElseThrow();
            manager.clean(group);
            manager.releaseSlot(job, "allocated");
            child.onExit().get(9, TimeUnit.SECONDS);
            assertFalse(Files.exists(temp.resolve("commit")));
            await().atMost(5, TimeUnit.SECONDS).until(() -> !manager.active(group));
        } finally {
            unblock.countDown();
        }
    }

    @Test
    void containerHeadroomIncludesChildMemoryWithoutDelegatedCgroups() {
        EngineConfig config = new EngineConfig();
        config.setWorkerLoadEnabled(true);
        config.setJobProcessLimit(2);
        config.setJobProcessHeapMb(192);
        WorkerLoadProtection gate = new WorkerLoadProtection(config);
        gate.update(.6, .1, .2, .3, false, 1024L << 20, Map.of());
        assertTrue(gate.remaining(0, 0, 0) > 0);
        OperatingSystemMXBean os = Mockito.mock(OperatingSystemMXBean.class);
        Mockito.when(os.getTotalPhysicalMemorySize()).thenReturn(256L << 20);
        Mockito.when(os.getFreePhysicalMemorySize()).thenReturn(32L << 20);
        try (MockedStatic<ManagementFactory> factory =
                Mockito.mockStatic(ManagementFactory.class)) {
            factory.when(() -> ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class))
                    .thenReturn(os);
            gate.sample(Map.of(), WorkerLoadProtection.Trigger.EXIT);
        }
        assertEquals("system memory", gate.busy());
        assertEquals(-1L, gate.remaining(0, 0, 0));
        assertEquals(.6, gate.systemLoad().getCpuPercentage());
        assertTrue(gate.systemLoad().getMemPercentage() >= .875);
    }

    @Test
    void heartbeatIncludesCpuQuotaAboveDelegatedJobs(@TempDir Path parent) throws Exception {
        Path jobs = Files.createDirectory(parent.resolve("jobs"));
        Files.writeString(jobs.resolve("memory.max"), "max");
        Files.writeString(jobs.resolve("cpu.max"), "max 100000");
        Files.writeString(parent.resolve("cgroup.controllers"), "cpu memory");
        Files.writeString(parent.resolve("cpu.max"), "50000 100000");
        Path stat = Files.writeString(parent.resolve("cpu.stat"), "usage_usec 0\n");
        EngineConfig config = new EngineConfig();
        config.setWorkerLoadEnabled(true);
        config.setWorkerLoadMaxSystemMemoryUsage(1);
        config.setWorkerLoadMaxDiskUsage(1);
        config.setJobProcessCgroupRoot(jobs.toString());
        WorkerLoadProtection gate = new WorkerLoadProtection(config);
        OperatingSystemMXBean os = Mockito.mock(OperatingSystemMXBean.class);
        Mockito.when(os.getSystemCpuLoad()).thenReturn(.3);
        try (MockedStatic<ManagementFactory> factory =
                Mockito.mockStatic(ManagementFactory.class)) {
            factory.when(() -> ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class))
                    .thenReturn(os);
            gate.sample(Map.of(), WorkerLoadProtection.Trigger.HEARTBEAT);
            for (int i = 1; i <= 3; i++) {
                // Saturate the quota even on slow CI. A launch refresh must not consume the delta.
                Files.writeString(stat, "user_usec 1\nusage_usec " + i * 60000000L + "\n");
                gate.sample(Map.of(), WorkerLoadProtection.Trigger.LAUNCH);
                gate.sample(Map.of(), WorkerLoadProtection.Trigger.HEARTBEAT);
                assertEquals(1.0, gate.systemLoad().getCpuPercentage());
            }
            assertEquals("CPU load", gate.busy());
            Files.writeString(stat, "user_usec 1\n");
            gate.sample(Map.of(), WorkerLoadProtection.Trigger.HEARTBEAT);
            assertNull(gate.systemLoad());
        }
    }

    @Test
    void disappearingCgroupDoesNotInvalidateWorkerLoad(@TempDir Path directory) throws Exception {
        EngineConfig config = new EngineConfig();
        config.setWorkerLoadEnabled(true);
        config.setJobProcessLimit(2);
        config.setJobProcessHeapMb(256);
        config.setJobProcessMemoryMb(512);
        config.setJobProcessCgroupRoot(directory.toString());
        Files.writeString(directory.resolve("memory.max"), "max");
        Path leaf = Files.createDirectory(directory.resolve("exited"));
        Path current = Files.writeString(leaf.resolve("memory.current"), "0");
        WorkerLoadProtection gate = new WorkerLoadProtection(config);
        gate.update(.1, .1, .2, .3, false, 768L << 20, Map.of());
        // Remove the real leaf on the sampler thread between discovery and the usage read.
        try (MockedStatic<Files> files =
                Mockito.mockStatic(Files.class, Mockito.CALLS_REAL_METHODS)) {
            files.when(() -> Files.readString(current))
                    .thenAnswer(
                            call -> {
                                Files.delete(current);
                                Files.delete(leaf);
                                return call.callRealMethod();
                            });
            gate.sample(Map.of(1L, leaf), WorkerLoadProtection.Trigger.EXIT);
        }
        assertTrue(Files.notExists(leaf));
        assertTrue(gate.sampleAgeMillis() >= 0);
        assertEquals(0L, gate.usage(leaf));
        // If the leaf still exists, missing accounting data must keep admission closed.
        Files.createDirectory(leaf);
        gate.sample(Map.of(1L, leaf), WorkerLoadProtection.Trigger.EXIT);
        assertEquals(-1L, gate.sampleAgeMillis());
    }

    // The launch path samples the OS again after a synthetic heartbeat. Keep host pressure
    // deterministic even on busy CI machines, while still reading any test cgroup files.
    private static WorkerLoadProtection withIdleHost(JobProcessManager manager) {
        WorkerLoadProtection load =
                (WorkerLoadProtection)
                        ReflectionUtils.getField(manager, JobProcessManager.class, "protection")
                                .orElseThrow();
        GlobalMemory memory = Mockito.mock(GlobalMemory.class);
        Mockito.when(memory.getTotal()).thenReturn(512L << 20);
        Mockito.when(memory.getAvailable()).thenReturn(512L << 20);
        ReflectionUtils.setField(load, "memory", memory);
        return load;
    }

    @Test
    void parallelForksRecheckMemoryAfterSlotGrants(@TempDir Path directory) throws Exception {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(2);
        config.setJobProcessHeapMb(256);
        config.setWorkerLoadEnabled(true);
        config.setWorkerLoadMaxSystemMemoryUsage(.8);
        config.setWorkerLoadMinAvailableMemoryMb(128);
        // Supply deterministic ancestor measurements without requiring cgroup privileges.
        config.setJobProcessCgroupRoot(directory.toString());
        Files.writeString(directory.resolve("memory.max"), Long.toString(1024L << 20));
        Path current = Files.writeString(directory.resolve("memory.current"), "0");
        CountDownLatch launching = new CountDownLatch(2);
        var pool = Executors.newFixedThreadPool(2);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS),
                        CompletableFuture.EXECUTOR,
                        null,
                        id -> {
                            launching.countDown();
                            try {
                                assertTrue(launching.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IOException(interrupted);
                            }
                        })) {
            WorkerLoadProtection load = withIdleHost(manager);
            load.update(.1, .1, .1, .1, false, 1024L << 20, Map.of());
            assertTrue(manager.reserve(71121L, "a"));
            assertTrue(manager.reserve(71122L, "b"));
            // 544 MiB free, but only 339 MiB below the threshold. The 128 MiB reserve
            // overlaps that margin. Exactly one fork should commit before the next heartbeat.
            Files.writeString(current, Long.toString(480L << 20));
            var first =
                    singleTaskInfo(
                            71121L,
                            1L,
                            new TaskGroupLocation(71121L, 1, 1L),
                            new IdleFinishingTask(71121L, 1L));
            var second =
                    singleTaskInfo(
                            71122L,
                            1L,
                            new TaskGroupLocation(71122L, 1, 1L),
                            new IdleFinishingTask(71122L, 1L));
            Future<TaskDeployState> left = pool.submit(() -> manager.deploy(first, "a"));
            Future<TaskDeployState> right = pool.submit(() -> manager.deploy(second, "b"));
            TaskDeployState a = left.get(20, TimeUnit.SECONDS);
            TaskDeployState b = right.get(20, TimeUnit.SECONDS);
            assertNotEquals(a.isSuccess(), b.isSuccess());
            assertTrue((a.isSuccess() ? b : a).getThrowableMsg().contains("insufficient memory"));
            assertEquals(.1, load.systemLoad().getCpuPercentage());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void aSuccessfulLaunchCannotSpendTheSameMemorySampleTwice() throws Exception {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(2);
        config.setJobProcessHeapMb(256);
        config.setWorkerLoadEnabled(true);
        config.setJobProcessMaxConcurrentStarts(1);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS),
                        CompletableFuture.EXECUTOR,
                        null)) {
            WorkerLoadProtection load = withIdleHost(manager);
            load.update(.1, .1, .2, .3, false, 384L << 20, Map.of());
            assertTrue(manager.reserve(71111L, "a"));
            TaskGroupLocation group = new TaskGroupLocation(71111L, 1, 1L);
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            71111L, 1L, group, new IdleFinishingTask(71111L, 1L)),
                                    "a")
                            .isSuccess());
            assertFalse(manager.reserve(71112L, "b"));
            // A new measurement now accounts for the first JVM.
            load.update(.1, .1, .2, .3, false, 384L << 20, Map.of());
            assertTrue(manager.reserve(71112L, "b"));
        }
    }

    @Test
    void checkpointCompletionBackpressuresWithoutLosingNotifications() throws Exception {
        long job = 71115L;
        TaskGroupLocation group = new TaskGroupLocation(job, 1, 1L);
        TaskLocation location = new TaskLocation(group, 1L, 0);
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setJobMetricsBackupInterval(60);
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CountDownLatch submitted = new CountDownLatch(33);
        CountDownLatch entered = new CountDownLatch(16);
        CountDownLatch finish = new CountDownLatch(1);
        List<String> callbacks = new CopyOnWriteArrayList<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.anyString(), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            callbacks.add(call.getArgument(0));
                            entered.countDown();
                            finish.await(10, TimeUnit.SECONDS);
                            return 1L;
                        });
        var pool = Executors.newFixedThreadPool(33);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        stores,
                        CompletableFuture.EXECUTOR,
                        null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job,
                                            1L,
                                            group,
                                            new IdleFinishingTask(job, location.getTaskID())))
                            .isSuccess());
            await().atMost(10, TimeUnit.SECONDS).until(() -> !manager.active(group));
            List<Future<?>> requests = new ArrayList<>();
            for (int i = 0; i < 33; i++) {
                long id = i;
                requests.add(
                        pool.submit(
                                () -> {
                                    submitted.countDown();
                                    manager.invoke(
                                            location,
                                            new CheckpointFinishedOperation(location, id, true));
                                }));
            }
            try {
                assertTrue(submitted.await(5, TimeUnit.SECONDS));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                for (Future<?> request : requests) {
                    if (request.isDone()) {
                        request.get();
                    }
                }
                assertThrows(
                        TimeoutException.class,
                        () -> requests.get(0).get(500, TimeUnit.MILLISECONDS));
            } finally {
                finish.countDown();
            }
            for (Future<?> request : requests) {
                request.get(5, TimeUnit.SECONDS);
            }
            assertEquals(33, callbacks.size());
            assertEquals(33, new HashSet<>(callbacks).size());
        } finally {
            finish.countDown();
            pool.shutdownNow();
        }
    }

    /** Hold the first start while the worker forwards the rest of a recovery burst. */
    public static final class StartProbeTask extends AbstractTask {
        public StartProbeTask(long job, TaskLocation location) {
            super(job, location);
        }

        @Override
        public synchronized void startCall() {
            executionContext.errorCounters().addAndGet(probeKey(jobID, "start"), 1L);
            super.startCall();
        }

        @Override
        public ProgressState call() throws InterruptedException {
            Thread.sleep(50);
            return ProgressState.MADE_PROGRESS;
        }

        @Override
        public Set<URL> getJarsUrl() {
            return emptySet();
        }

        @Override
        public Set<ConnectorJarIdentifier> getConnectorPluginJars() {
            return emptySet();
        }
    }

    @Test
    @Timeout(45)
    void startNotificationsSurviveConcurrentFanOut() throws Exception {
        long job = 71126L;
        TaskGroupLocation group = new TaskGroupLocation(job, 1, 1L);
        TaskLocation location = new TaskLocation(group, 1L, 0);
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger started = new AtomicInteger();
        Mockito.when(stores.errorHandlerCounterStore().addAndGet(probeKey(job, "start"), 1L))
                .thenAnswer(
                        call -> {
                            entered.countDown();
                            assertTrue(release.await(15, TimeUnit.SECONDS));
                            return (long) started.incrementAndGet();
                        });
        // Use a single task to isolate IPC admission from task scheduling and state size.
        int count = JobProcessChannel.RESERVED_CHECKPOINT_PENDING + 1;
        var pool = Executors.newFixedThreadPool(count);
        var replies = new ExecutorCompletionService<Void>(pool);
        CountDownLatch submitted = new CountDownLatch(count);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        stores,
                        CompletableFuture.EXECUTOR,
                        null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job, 1L, group, new StartProbeTask(job, location)))
                            .isSuccess());
            try {
                for (int i = 0; i < count; i++) {
                    replies.submit(
                            () -> {
                                submitted.countDown();
                                manager.invoke(location, new NotifyTaskStartOperation(location));
                                return null;
                            });
                }
                assertTrue(submitted.await(5, TimeUnit.SECONDS));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                // A BUSY reply would complete early, before the task can accept any start.
                Future<Void> early = replies.poll(500, TimeUnit.MILLISECONDS);
                if (early != null) {
                    early.get();
                }
                assertNull(early, "Start acknowledged before the task was released");
            } finally {
                release.countDown();
            }
            for (int i = 0; i < count; i++) {
                replies.take().get();
            }
            assertEquals(count, started.get());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    void checkpointFanOutAboveReservedCapacityBackpressuresWithoutOverload() throws Exception {
        long job = 71125L;
        TaskGroupLocation group = new TaskGroupLocation(job, 1, 1L);
        TaskLocation location = new TaskLocation(group, 1L, 0);
        int totalCallbacks = JobProcessChannel.RESERVED_CHECKPOINT_PENDING + 16;
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setJobMetricsBackupInterval(60);
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CountDownLatch entered = new CountDownLatch(16);
        CountDownLatch finish = new CountDownLatch(1);
        List<String> callbacks = new CopyOnWriteArrayList<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.anyString(), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            callbacks.add(call.getArgument(0));
                            entered.countDown();
                            finish.await(10, TimeUnit.SECONDS);
                            return 1L;
                        });
        var pool = Executors.newFixedThreadPool(totalCallbacks);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        stores,
                        CompletableFuture.EXECUTOR,
                        null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job,
                                            1L,
                                            group,
                                            new IdleFinishingTask(job, location.getTaskID())))
                            .isSuccess());
            await().atMost(10, TimeUnit.SECONDS).until(() -> !manager.active(group));
            List<Future<?>> requests = new ArrayList<>();
            for (int i = 0; i < totalCallbacks; i++) {
                long id = i;
                requests.add(
                        pool.submit(
                                () ->
                                        manager.invoke(
                                                location,
                                                new CheckpointFinishedOperation(
                                                        location, id, true))));
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            finish.countDown();
            for (Future<?> request : requests) {
                request.get(15, TimeUnit.SECONDS);
            }
            assertEquals(totalCallbacks, callbacks.size());
            assertEquals(totalCallbacks, new HashSet<>(callbacks).size());
        } finally {
            finish.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    void checkpointIpcMakesProgressWhenOrdinaryChannelBudgetIsSaturated() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        CountDownLatch releaseOrdinary = new CountDownLatch(1);
        AtomicBoolean disconnected = new AtomicBoolean(false);
        try (PipedInputStream toWorker = new PipedInputStream(1024 * 1024);
                PipedOutputStream fromChild = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(1024 * 1024);
                PipedOutputStream fromWorker = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer, toWorker, fromWorker, e -> disconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer, toChild, fromChild, e -> disconnected.set(true))) {
            // Saturate worker->child ordinary pending capacity before the child drains frames.
            List<CompletableFuture<Integer>> ordinary = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.MAX_ORDINARY_PENDING; i++) {
                ordinary.add(worker.request("invoke", i));
            }
            // The next ordinary request must be rejected while checkpoint and control stay open.
            CompletableFuture<Integer> rejectedOrdinary = worker.request("invoke", 9999);
            assertTrue(rejectedOrdinary.isCompletedExceptionally());
            Throwable overload =
                    assertThrows(
                                    java.util.concurrent.ExecutionException.class,
                                    () -> rejectedOrdinary.get(5, TimeUnit.SECONDS))
                            .getCause();
            assertTrue(overload instanceof IOException);

            // Even with ordinary capacity 100% full, all reserved checkpoint callbacks and control
            // commands must be admitted into pending.
            List<CompletableFuture<Integer>> checkpoints = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.RESERVED_CHECKPOINT_PENDING; i++) {
                checkpoints.add(worker.request(JobProcessChannel.CHECKPOINT_CALLBACK, i));
            }
            List<CompletableFuture<Integer>> cancels = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.RESERVED_CONTROL_PENDING; i++) {
                cancels.add(worker.request("cancel", i));
            }

            // Start both endpoints with ordinary "invoke" blocked on the child handler pool.
            worker.start((command, data) -> data.readObject());
            child.start(
                    (command, data) -> {
                        int value = data.readObject();
                        if ("invoke".equals(command)) {
                            releaseOrdinary.await(15, TimeUnit.SECONDS);
                        }
                        return value;
                    });

            // All reserved checkpoint callbacks and control commands complete while ordinary
            // handlers remain saturated.
            for (int i = 0; i < checkpoints.size(); i++) {
                assertEquals(i, checkpoints.get(i).get(10, TimeUnit.SECONDS));
            }
            for (int i = 0; i < cancels.size(); i++) {
                assertEquals(i, cancels.get(i).get(10, TimeUnit.SECONDS));
            }
            assertFalse(disconnected.get());
        } finally {
            releaseOrdinary.countDown();
        }

        // Verify the reverse direction (child->worker): checkpoint master acknowledgements stay
        // admitted and complete even while ordinary "member" requests saturate the child channel.
        CountDownLatch releaseMember = new CountDownLatch(1);
        AtomicBoolean reverseDisconnected = new AtomicBoolean(false);
        try (PipedInputStream toWorker = new PipedInputStream(1024 * 1024);
                PipedOutputStream fromChild = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(1024 * 1024);
                PipedOutputStream fromWorker = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer,
                                toWorker,
                                fromWorker,
                                e -> reverseDisconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer,
                                toChild,
                                fromChild,
                                e -> reverseDisconnected.set(true))) {
            List<CompletableFuture<Integer>> ordinary = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.MAX_ORDINARY_PENDING; i++) {
                ordinary.add(child.request("member", i));
            }
            CompletableFuture<Integer> rejectedMember = child.request("member", 9999);
            assertTrue(rejectedMember.isCompletedExceptionally());

            List<CompletableFuture<Integer>> masterAcks = new ArrayList<>();
            for (int i = 0; i < JobProcessChannel.RESERVED_CHECKPOINT_PENDING; i++) {
                masterAcks.add(child.request(JobProcessChannel.CHECKPOINT_MASTER, i));
            }
            child.start((command, data) -> data.readObject());
            worker.start(
                    (command, data) -> {
                        int value = data.readObject();
                        if ("member".equals(command)) {
                            releaseMember.await(15, TimeUnit.SECONDS);
                        }
                        return value;
                    });
            for (int i = 0; i < masterAcks.size(); i++) {
                assertEquals(i, masterAcks.get(i).get(10, TimeUnit.SECONDS));
            }
            assertFalse(reverseDisconnected.get());
        } finally {
            releaseMember.countDown();
        }
    }

    @Test
    @Timeout(30)
    void inFlightSerializationChargesBytesAndReturnsThemOnFailure() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        CountDownLatch encoding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DataSerializable blocker =
                new DataSerializable() {
                    @Override
                    public void writeData(ObjectDataOutput out) throws IOException {
                        encoding.countDown();
                        try {
                            release.await(15, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        throw new IOException("injected serialization failure");
                    }

                    @Override
                    public void readData(ObjectDataInput in) {
                        throw new AssertionError("Partial frame was delivered");
                    }
                };
        var pool = Executors.newSingleThreadExecutor();
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream output = new PipedOutputStream(input);
                JobProcessChannel channel =
                        new JobProcessChannel(serializer, input, output, ignored -> {})) {
            // Hold a frame in the encoder before enqueueing it. A second request cannot
            // spend the same bytes, even though the writer queue is completely empty.
            Future<CompletableFuture<Object>> first =
                    pool.submit(
                            () -> channel.request("member", new byte[25 * 1024 * 1024], blocker));
            try {
                assertTrue(encoding.await(10, TimeUnit.SECONDS));
                assertTrue(channel.underPressure());
                assertTrue(
                        channel.request("member", new byte[8 * 1024 * 1024])
                                .isCompletedExceptionally());
                assertEquals(0, input.available());
            } finally {
                release.countDown();
            }
            assertTrue(first.get(5, TimeUnit.SECONDS).isCompletedExceptionally());
            assertFalse(channel.underPressure());
            assertFalse(
                    channel.request("member", new byte[8 * 1024 * 1024])
                            .isCompletedExceptionally());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /** A flushed checkpoint still occupies the peer's buffer until its master RPC finishes. */
    @Test
    void disconnectFailureStillCompletesEveryInflightRequest() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        try (PipedInputStream requests = new PipedInputStream();
                PipedInputStream replies = new PipedInputStream();
                PipedOutputStream output = new PipedOutputStream(requests);
                JobProcessChannel channel =
                        new JobProcessChannel(
                                serializer,
                                replies,
                                output,
                                failure -> {
                                    throw new IllegalStateException("termination failed");
                                })) {
            CompletableFuture<Boolean> first = channel.request("first");
            CompletableFuture<Boolean> second = channel.request("second");
            assertThrows(IllegalStateException.class, channel::close);
            assertTrue(first.isCompletedExceptionally());
            assertTrue(second.isCompletedExceptionally());
        }
    }

    @Test
    @Timeout(30)
    void slowCheckpointHandlerRetainsBytesButDoesNotDisconnectLease() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean disconnected = new AtomicBoolean();
        try (PipedInputStream requests = new PipedInputStream(256 * 1024);
                PipedInputStream replies = new PipedInputStream();
                PipedOutputStream upload = new PipedOutputStream(requests);
                PipedOutputStream download = new PipedOutputStream(replies);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer, requests, download, e -> disconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer, replies, upload, e -> disconnected.set(true))) {
            worker.start(
                    (command, data) -> {
                        if (JobProcessChannel.CHECKPOINT_MASTER.equals(command)) {
                            received.countDown();
                            return release.await(20, TimeUnit.SECONDS);
                        }
                        return true;
                    });
            child.start((command, data) -> null);
            byte[] state = new byte[JobProcessChannel.MAX_CHECKPOINT_BYTES / 2 + 1];
            CompletableFuture<Boolean> first =
                    child.request(JobProcessChannel.CHECKPOINT_MASTER, state);
            assertTrue(received.await(5, TimeUnit.SECONDS));
            CompletableFuture<Boolean> second =
                    child.request(JobProcessChannel.CHECKPOINT_MASTER, state);
            assertTrue(
                    assertThrows(ExecutionException.class, () -> second.get(5, TimeUnit.SECONDS))
                                    .getCause()
                            instanceof IOException);
            assertEquals(Boolean.TRUE, child.request("lease").get(5, TimeUnit.SECONDS));
            release.countDown();
            assertTrue(first.get(5, TimeUnit.SECONDS));
            assertEquals(
                    Boolean.TRUE,
                    child.request(JobProcessChannel.CHECKPOINT_MASTER, state)
                            .get(5, TimeUnit.SECONDS));
            assertFalse(disconnected.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(30)
    void largeCheckpointLeaseAndRepliesProgressWhenOrdinaryBytesAreSaturated() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        CountDownLatch releaseOrdinary = new CountDownLatch(1);
        CountDownLatch replyQueued = new CountDownLatch(1);
        AtomicBoolean disconnected = new AtomicBoolean(false);
        // Keep the child->worker pipe smaller than one 4 MiB ordinary frame so frames stay queued
        // in the child's writer and exhaust the ordinary outbound byte pool before worker starts.
        try (PipedInputStream toWorker = new PipedInputStream(256 * 1024);
                PipedOutputStream fromChild = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(65536);
                PipedOutputStream fromWorker = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer, toWorker, fromWorker, e -> disconnected.set(true));
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer, toChild, fromChild, e -> disconnected.set(true))) {
            child.start(
                    (command, data) -> {
                        if ("ping".equals(command)) {
                            replyQueued.countDown();
                            return "pong";
                        }
                        return null;
                    });

            // Fill ordinary outbound bytes (~31.5 MiB) so ordinary byte headroom is exhausted.
            byte[] ordinaryChunk = new byte[4 * 1024 * 1024 - 64 * 1024];
            List<CompletableFuture<Integer>> ordinary = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                ordinary.add(child.request("member", ordinaryChunk));
            }
            CompletableFuture<Integer> saturatedOrdinary =
                    child.request("member", new byte[1024 * 1024]);
            assertTrue(saturatedOrdinary.isCompletedExceptionally());
            assertTrue(
                    assertThrows(
                                            java.util.concurrent.ExecutionException.class,
                                            () -> saturatedOrdinary.get(5, TimeUnit.SECONDS))
                                    .getCause()
                            instanceof IOException);
            assertFalse(disconnected.get());

            // An oversized individual request must fail explicitly without closing the channel.
            CompletableFuture<Integer> oversizedOrdinary =
                    child.request("member", new byte[JobProcessChannel.MAX_ORDINARY_BYTES + 1024]);
            assertTrue(oversizedOrdinary.isCompletedExceptionally());
            assertFalse(disconnected.get());

            // While ordinary writes hold ~31.5 MiB (leaving <1 MiB of ordinary budget), enqueue a
            // valid >1 MiB (2 MiB) checkpoint acknowledgement, a lease renewal, and a peer reply.
            byte[] checkpointState = new byte[2 * 1024 * 1024];
            checkpointState[0] = 42;
            checkpointState[checkpointState.length - 1] = 99;
            CompletableFuture<Integer> checkpointAck =
                    child.request(JobProcessChannel.CHECKPOINT_MASTER, checkpointState);
            CompletableFuture<Boolean> leaseRenew = child.request("lease");
            CompletableFuture<String> peerReply = worker.request("ping");
            assertTrue(replyQueued.await(5, TimeUnit.SECONDS));
            assertFalse(checkpointAck.isCompletedExceptionally());
            assertFalse(leaseRenew.isCompletedExceptionally());
            assertFalse(disconnected.get());

            // Start the worker with ordinary "member" blocked while checkpoint and lease run.
            worker.start(
                    (command, data) -> {
                        if ("member".equals(command)) {
                            Object request = data.readObject();
                            if (request instanceof RestoredSplitOperation
                                    || request instanceof AssignSplitOperation) {
                                return request.getClass().getSimpleName();
                            }
                            releaseOrdinary.await(15, TimeUnit.SECONDS);
                            return ((byte[]) request).length;
                        }
                        if (JobProcessChannel.CHECKPOINT_MASTER.equals(command)) {
                            byte[] state = data.readObject();
                            assertEquals(42, state[0]);
                            assertEquals(99, state[state.length - 1]);
                            return state.length;
                        }
                        if ("lease".equals(command)) {
                            return Boolean.TRUE;
                        }
                        return null;
                    });

            assertEquals(checkpointState.length, checkpointAck.get(15, TimeUnit.SECONDS));
            assertEquals(Boolean.TRUE, leaseRenew.get(15, TimeUnit.SECONDS));
            assertEquals("pong", peerReply.get(15, TimeUnit.SECONDS));
            // The ordinary pool still has less than 1 MiB. Both 2 MiB split transfers must
            // use the state pool without changing the member command.
            TaskLocation reader = new TaskLocation(new TaskGroupLocation(1L, 1, 2L), 1L, 0);
            for (Object op :
                    List.of(
                            new RestoredSplitOperation(reader, List.of(checkpointState), 0),
                            new AssignSplitOperation<>(reader, List.of(checkpointState)))) {
                assertEquals(
                        op.getClass().getSimpleName(),
                        child.request("member", op).get(5, TimeUnit.SECONDS));
            }
            // The lease passed all eight frames in the pipe, but their handlers still own the
            // bytes. Cancelling a caller's future must not free remote capacity either.
            assertTrue(ordinary.remove(0).cancel(false));
            assertTrue(child.request("member", new byte[1024 * 1024]).isCompletedExceptionally());
            assertFalse(disconnected.get());
            assertEquals(Boolean.TRUE, child.request("lease").get(5, TimeUnit.SECONDS));
            releaseOrdinary.countDown();
            for (CompletableFuture<Integer> req : ordinary) {
                assertEquals(ordinaryChunk.length, req.get(15, TimeUnit.SECONDS));
            }
            assertEquals(
                    ordinaryChunk.length,
                    child.request("member", ordinaryChunk).get(5, TimeUnit.SECONDS));
            assertFalse(disconnected.get());
        } finally {
            releaseOrdinary.countDown();
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "SEATUNNEL_TEST_CGROUP_ROOT", matches = ".+")
    void deadChildDoesNotLookAliveWhenItsEmptyCgroupIsBusy() throws Exception {
        long job = 71116L;
        String root = System.getenv("SEATUNNEL_TEST_CGROUP_ROOT");
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(2);
        config.setJobProcessHeapMb(256);
        config.setJobProcessMemoryMb(640);
        config.setJobProcessCpuMillis(500);
        config.setJobProcessCgroupRoot(root);
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CompletableFuture<Long> started = new CompletableFuture<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq(probeKey(job, "pid")), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            started.complete(call.getArgument(1));
                            return 1L;
                        });
        TaskGroupLocation group = new TaskGroupLocation(job, 1, 1L);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        stores,
                        CompletableFuture.EXECUTOR,
                        JobProcessCgroup.from(config))) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job,
                                            1L,
                                            group,
                                            new PidReportingTask(1L, probeKey(job, "pid"))))
                            .isSuccess());
            ProcessHandle child = ProcessHandle.of(started.get(10, TimeUnit.SECONDS)).orElseThrow();
            try (var dirs = Files.newDirectoryStream(Path.of(root), "seatunnel-" + job + "-*")) {
                Path leaf = dirs.iterator().next();
                Path blocker = Files.createDirectory(leaf.resolve("busy"));
                try {
                    assertTrue(child.destroyForcibly());
                    child.onExit().get(5, TimeUnit.SECONDS);
                    await().atMost(15, TimeUnit.SECONDS).until(() -> !manager.active(group));
                    WorkerProfile profile = server.getSlotService().getWorkerProfile();
                    manager.describe(profile);
                    assertEquals("job process cleanup failed", profile.processRejection());
                    assertFalse(manager.reserve(job, "retry"));
                } finally {
                    Files.delete(blocker);
                }
                manager.sampleLoad();
                assertTrue(Files.notExists(leaf));
                assertTrue(manager.reserve(job, "retry"));
            }
        }
    }

    @Test
    void preAllocationSharesOneStartupAndSurvivesStaleRelease() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(2);
        config.setJobProcessMaxConcurrentStarts(1);
        config.setJobProcessMaxSlots(2);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        Mockito.mock(EngineStateStores.class),
                        CompletableFuture.EXECUTOR,
                        null)) {
            assertTrue(manager.reserve(1, "first"));
            WorkerProfile profile = server.getSlotService().getWorkerProfile();
            manager.describe(profile);
            WorkerProfile remote =
                    nodeEngine
                            .getSerializationService()
                            .toObject(nodeEngine.getSerializationService().toData(profile));
            assertTrue(remote.accepts(1));
            assertFalse(remote.accepts(2));
            assertEquals(profile.getAttributes(), remote.getAttributes());
            assertTrue(manager.reserve(1, "second"));
            assertFalse(manager.reserve(1, "third"));
            manager.releaseSlot(1, "first");
            manager.releaseSlot(1, "first");
            assertFalse(manager.reserve(2, "another"));
            manager.releaseSlot(1, "second");
            assertTrue(manager.reserve(2, "another"));
        }
    }

    @Test
    void concurrentJobsCannotBothClaimTheLastProcess() throws Exception {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        try (JobProcessManager manager =
                new JobProcessManager(
                        server.getTaskExecutionService(),
                        config,
                        Mockito.mock(EngineStateStores.class),
                        CompletableFuture.EXECUTOR,
                        null)) {
            CompletableFuture<Void> start = new CompletableFuture<>();
            Future<Boolean> first = start.thenApplyAsync(ignored -> manager.reserve(1, "first"));
            Future<Boolean> second = start.thenApplyAsync(ignored -> manager.reserve(2, "second"));
            start.complete(null);
            boolean granted = first.get(10, TimeUnit.SECONDS);
            assertNotEquals(granted, second.get(10, TimeUnit.SECONDS).booleanValue());
            manager.releaseSlot(granted ? 1 : 2, granted ? "first" : "second");
            assertTrue(manager.reserve(3, "after-rollback"));
        }
    }

    @Test
    void pressureRecoversOnlyAfterHealthySamplesAndPendingMemoryIsCharged() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(8);
        config.setJobProcessTotalCpuMillis(2000);
        config.setJobProcessTotalMemoryMb(3072);
        config.setJobProcessMemoryMb(1024);
        config.setJobProcessCpuMillis(1000);
        assertEquals(2, WorkerLoadProtection.capacity(config));
        config.setJobProcessTotalMemoryMb(1023);
        assertThrows(IllegalArgumentException.class, () -> WorkerLoadProtection.capacity(config));
        config.setJobProcessTotalMemoryMb(3072);
        config.setWorkerLoadEnabled(true);
        WorkerLoadProtection gate = new WorkerLoadProtection(config);
        assertNotNull(gate.busy());
        long available = 1536L * 1024 * 1024;
        for (int i = 0; i < 3; i++) {
            gate.update(.9, .2, .4, .5, false, available, Map.of());
        }
        assertEquals("CPU load", gate.busy());
        for (int i = 0; i < 5; i++) {
            gate.update(.2, .2, .4, .5, false, available, Map.of());
        }
        assertNotNull(gate.busy());
        gate.update(.2, .2, .4, .5, false, available, Map.of());
        assertNull(gate.busy());
        assertEquals(1L, gate.remaining(0, 0, 0));
        assertEquals(0L, gate.remaining(1, 1, 0));
        assertEquals(1L, gate.remaining(1, 0, 512L * 1024 * 1024));
        gate.update(.2, .2, .95, .5, false, available, Map.of());
        assertEquals("system memory", gate.busy());
        assertTrue(gate.remaining(1, 0, available) < 0);
    }

    /**
     * A non-last task group must complete fallback close() before reporting terminal status while a
     * sibling keeps the child JVM alive, preventing an old close-side commit from racing with a
     * replacement attempt.
     */
    @ParameterizedTest
    @EnumSource(
            value = ThreadShareMode.class,
            names = {"OFF", "ALL"})
    @Timeout(30)
    void nonLastGroupFinishesCloseBeforeReportingTerminalStatus(
            ThreadShareMode mode, @TempDir Path temp) throws Exception {
        Path sinkLog = temp.resolve("sink-commits.log");
        long jobId = 71001L;
        TaskGroupLocation g1 = new TaskGroupLocation(jobId, 1, 1L);
        TaskGroupLocation g2 = new TaskGroupLocation(jobId, 1, 2L);

        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        List<TaskExecutionState> reported = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(
                        call -> {
                            reported.add(call.getArgument(1));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CountDownLatch closeEntered = new CountDownLatch(1);
        CountDownLatch allowCloseToFinish = new CountDownLatch(1);
        CompletableFuture<Long> siblingPid = new CompletableFuture<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(
                                        Mockito.eq(probeKey(jobId, "sibling")), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            siblingPid.complete(call.getArgument(1));
                            return 1L;
                        });
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(
                                        Mockito.eq(probeKey(jobId, "close-entered")),
                                        Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            closeEntered.countDown();
                            assertTrue(allowCloseToFinish.await(15, TimeUnit.SECONDS));
                            return 1L;
                        });

        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(mode);
        boolean failOnCall = mode == ThreadShareMode.ALL;

        try (JobProcessManager manager =
                new JobProcessManager(owner, config, stores, CompletableFuture.EXECUTOR, null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobId,
                                            101L,
                                            g2,
                                            new PidReportingTask(2L, probeKey(jobId, "sibling"))))
                            .isSuccess());
            long childPid = siblingPid.get(15, TimeUnit.SECONDS);
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobId,
                                            102L,
                                            g1,
                                            new BarrierCloseTask(jobId, 1L, sinkLog, failOnCall)))
                            .isSuccess());

            // The cooperative task fails on its own. Cancel the blocking task explicitly.
            if (!failOnCall) {
                manager.cancel(g1);
            }
            assertTrue(closeEntered.await(15, TimeUnit.SECONDS));

            // While g1's close() is paused, terminal status MUST NOT be reported to the master.
            TimeUnit.MILLISECONDS.sleep(300);
            assertTrue(
                    reported.isEmpty(),
                    "Terminal status reported before non-last task group close() finished");
            assertFalse(Files.exists(sinkLog));

            // Release close() -> old commit finishes first, then the terminal state is reported.
            allowCloseToFinish.countDown();
            await().atMost(15, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    reported.stream()
                                            .anyMatch(s -> g1.equals(s.getTaskGroupLocation())));

            assertEquals(
                    failOnCall ? ExecutionState.FAILED : ExecutionState.CANCELED,
                    reported.get(0).getExecutionState());
            assertTrue(Files.exists(sinkLog));
            assertEquals("old-close-committed\n", Files.readString(sinkLog));
            // Sibling g2 is still running in the exact same child JVM.
            assertTrue(manager.active(g2));
            assertTrue(ProcessHandle.of(childPid).map(ProcessHandle::isAlive).orElse(false));
        } finally {
            allowCloseToFinish.countDown();
        }
    }

    /**
     * F1: When an idle reader group finishes alone on a worker, its finished context and child JVM
     * stay reachable for later checkpoint completion callbacks and takeover replay until explicit
     * clean() retires the retained group and frees worker capacity.
     */
    @Test
    @Timeout(30)
    void finishedIdleGroupRemainsReachableForLateCheckpointsUntilClean() throws Exception {
        long jobId = 72001L;
        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch acknowledge = new CountDownLatch(1);
        long taskId = 11L;
        TaskGroupLocation group = new TaskGroupLocation(jobId, 1, 1L);
        TaskLocation taskLoc = new TaskLocation(group, taskId, 0);

        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        CompletableFuture<TaskExecutionState> terminal = new CompletableFuture<>();
        Mockito.doAnswer(
                        call -> {
                            if (attempts.incrementAndGet() == 1) {
                                throw new HazelcastOverloadException("no call ID");
                            }
                            terminal.complete(call.getArgument(1));
                            assertTrue(acknowledge.await(15, TimeUnit.SECONDS));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        List<String> checkpointCallbacks = new CopyOnWriteArrayList<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.anyString(), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            checkpointCallbacks.add(call.getArgument(0));
                            return 1L;
                        });

        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);

        try (JobProcessManager manager =
                new JobProcessManager(owner, config, stores, CompletableFuture.EXECUTOR, null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobId,
                                            201L,
                                            group,
                                            new IdleFinishingTask(jobId, taskLoc.getTaskID())))
                            .isSuccess());

            TaskExecutionState finished = terminal.get(15, TimeUnit.SECONDS);
            assertEquals(ExecutionState.FINISHED, finished.getExecutionState());
            assertEquals(Long.valueOf(201L), finished.getExecutionId());
            // The Worker has released this task, but the recovering Master still needs its ID.
            assertFalse(manager.active(group));
            SeaTunnelServer worker = Mockito.mock(SeaTunnelServer.class);
            Mockito.when(worker.getTaskExecutionService()).thenReturn(owner);
            Mockito.when(owner.getProcesses()).thenReturn(manager);
            CheckTaskGroupIsExecutingOperation probe =
                    new CheckTaskGroupIsExecutingOperation(group);
            probe.setService(worker);
            try {
                probe.runInternal();
                assertEquals(Long.valueOf(201L), probe.getResponse());
                // Replaying DEPLOYING while the acknowledgement is pending must not restart it.
                assertTrue(
                        manager.deploy(
                                        singleTaskInfo(
                                                jobId,
                                                201L,
                                                group,
                                                new IdleFinishingTask(jobId, taskLoc.getTaskID())))
                                .isSuccess());
                assertFalse(manager.active(group));
            } finally {
                acknowledge.countDown();
            }
            await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> manager.pendingTerminalExecution(group) == null);
            probe.runInternal();
            assertEquals(Boolean.FALSE, probe.getResponse());
            assertEquals(2, attempts.get());

            TaskGroupLocation otherJob = new TaskGroupLocation(jobId + 1, 1, 1L);
            TaskDeployState overCapacity =
                    manager.deploy(
                            singleTaskInfo(
                                    jobId + 1,
                                    202L,
                                    otherJob,
                                    new IdleFinishingTask(jobId + 1, 12L)));
            assertFalse(overCapacity.isSuccess());
            assertTrue(overCapacity.getThrowableMsg().contains("job-process-limit"));

            // Simulate closing checkpoint N replay + two subsequent checkpoints N+1 and N+2.
            for (long cpId : new long[] {10L, 11L, 12L}) {
                manager.invoke(taskLoc, new CheckpointFinishedOperation(taskLoc, cpId, true));
            }
            assertEquals(
                    List.of(
                            probeKey(jobId, "cp-10"),
                            probeKey(jobId, "cp-11"),
                            probeKey(jobId, "cp-12")),
                    checkpointCallbacks);

            // Explicit CleanTaskGroupContextOperation retires the retained child and frees
            // capacity.
            manager.clean(group);
            await().atMost(15, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                TaskDeployState next =
                                        manager.deploy(
                                                singleTaskInfo(
                                                        jobId + 2,
                                                        203L,
                                                        new TaskGroupLocation(jobId + 2, 1, 1L),
                                                        new IdleFinishingTask(jobId + 2, 13L)));
                                if (next.isSuccess()) {
                                    manager.clean(new TaskGroupLocation(jobId + 2, 1, 1L));
                                    return true;
                                }
                                return false;
                            });
        }
    }

    /**
     * F2 (Worker + Master): (a) When a child dies during an in-flight deploy alongside an accepted
     * sibling, only the sibling receives an async FAILED report (carrying its executionId); (b) a
     * delayed FAILED report for an obsolete executionId arriving at JobMaster after a replacement
     * vertex is running leaves the replacement state, error, and slot untouched, while master
     * reattachment (unknown executionId) still accepts live task reports.
     */
    @Test
    @Timeout(30)
    void delayedOldChildFailureDoesNotAffectReplacementVertexOrReleaseItsSlot() throws Exception {
        // Part A: Worker single terminal path for deploying group + async FAILED for sibling.
        long jobId = 73001L;
        TaskGroupLocation siblingLoc = new TaskGroupLocation(jobId, 1, 1L);
        TaskGroupLocation deployingLoc = new TaskGroupLocation(jobId, 1, 2L);

        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        List<TaskExecutionState> workerReports = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(
                        call -> {
                            workerReports.add(call.getArgument(1));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CompletableFuture<Long> childPidFuture = new CompletableFuture<>();
        CountDownLatch lookupStarted = new CountDownLatch(1);
        CountDownLatch releaseLookup = new CountDownLatch(1);
        CountDownLatch heldInDeploy = new CountDownLatch(1);
        CountDownLatch releaseDeploy = new CountDownLatch(1);
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(
                                        Mockito.eq(probeKey(jobId, "sibling-ready")),
                                        Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            childPidFuture.complete(call.getArgument(1));
                            return 1L;
                        });
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(
                                        Mockito.eq(probeKey(jobId, "hold-deploy")),
                                        Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            heldInDeploy.countDown();
                            assertTrue(releaseDeploy.await(15, TimeUnit.SECONDS));
                            return 1L;
                        });

        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        BlockingQueue<Runnable> callbacks = new LinkedBlockingQueue<>();
        try (JobProcessManager manager =
                new JobProcessManager(owner, config, stores, callbacks::add, null)) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobId,
                                            301L,
                                            siblingLoc,
                                            new PidReportingTask(
                                                    1L, probeKey(jobId, "sibling-ready"))))
                            .isSuccess());
            ProcessHandle child =
                    ProcessHandle.of(childPidFuture.get(15, TimeUnit.SECONDS)).orElseThrow();

            Future<TaskDeployState> secondDeploy =
                    CompletableFuture.supplyAsync(
                            () ->
                                    manager.deploy(
                                            singleTaskInfo(
                                                    jobId,
                                                    302L,
                                                    deployingLoc,
                                                    new PidReportingTask(
                                                            2L, probeKey(jobId, "hold-deploy")))));
            assertTrue(heldInDeploy.await(15, TimeUnit.SECONDS));

            // Keep one more deployment reserved until after exit. Its synchronous failure
            // must not also appear as an asynchronous lost-group notification.
            TaskGroupImmutableInformation resolving =
                    Mockito.spy(
                            singleTaskInfo(
                                    jobId,
                                    303L,
                                    new TaskGroupLocation(jobId, 1, 3L),
                                    new IdleFinishingTask(jobId, 3L)));
            Mockito.doAnswer(
                            call -> {
                                lookupStarted.countDown();
                                assertTrue(releaseLookup.await(20, TimeUnit.SECONDS));
                                return call.callRealMethod();
                            })
                    .when(resolving)
                    .getJars();
            Future<TaskDeployState> thirdDeploy =
                    CompletableFuture.supplyAsync(() -> manager.deploy(resolving));
            assertTrue(lookupStarted.await(10, TimeUnit.SECONDS));
            assertTrue(child.destroyForcibly());
            assertFalse(secondDeploy.get(15, TimeUnit.SECONDS).isSuccess());

            // Drain exited() and its queued lost-group callback(s).
            Runnable exitCb = callbacks.poll(10, TimeUnit.SECONDS);
            assertNotNull(exitCb);
            exitCb.run();
            assertFalse(thirdDeploy.isDone());
            releaseLookup.countDown();
            assertFalse(thirdDeploy.get(10, TimeUnit.SECONDS).isSuccess());
            Runnable siblingCb = callbacks.poll(10, TimeUnit.SECONDS);
            assertNotNull(siblingCb);
            siblingCb.run();
            // No extra callback should have been queued for deployingLoc.
            assertEquals(null, callbacks.poll(200, TimeUnit.MILLISECONDS));

            assertEquals(1, workerReports.size());
            assertEquals(siblingLoc, workerReports.get(0).getTaskGroupLocation());
            assertEquals(ExecutionState.FAILED, workerReports.get(0).getExecutionState());
            assertEquals(Long.valueOf(301L), workerReports.get(0).getExecutionId());
        } finally {
            releaseLookup.countDown();
            releaseDeploy.countDown();
        }

        // Part B: Master-side attempt guard against delayed FAILED after replacement is running.
        long masterJobId =
                instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("delayed-failure-guard");
        JobContext jobContext = new JobContext(masterJobId);
        jobContext.setJobMode(JobMode.BATCH);
        jobConfig.setJobContext(jobContext);
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "batch_fake_to_console.conf",
                        "delayed-failure-guard-" + masterJobId,
                        masterJobId);
        JobImmutableInformation jobInfo =
                new JobImmutableInformation(
                        masterJobId,
                        "delayed-failure-guard",
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        IMap<Object, Object> stateIMap =
                nodeEngine.getHazelcastInstance().getMap("test-f2-state-" + masterJobId);
        IMap<Object, Long[]> timestampsIMap =
                nodeEngine.getHazelcastInstance().getMap("test-f2-ts-" + masterJobId);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> slotsIMap =
                nodeEngine.getHazelcastInstance().getMap("test-f2-slots-" + masterJobId);
        IMap<Long, JobInfo> runningInfoIMap =
                nodeEngine.getHazelcastInstance().getMap("test-f2-info-" + masterJobId);

        ResourceManager resourceManager = Mockito.mock(ResourceManager.class);
        Mockito.when(resourceManager.releaseResources(Mockito.anyLong(), Mockito.anyList()))
                .thenReturn(CompletableFuture.completedFuture(null));
        JobHistoryService historyService = Mockito.mock(JobHistoryService.class);
        var executor = Executors.newSingleThreadExecutor();
        try {
            JobMaster jobMaster =
                    new JobMaster(
                            masterJobId,
                            nodeEngine.getSerializationService().toData(jobInfo),
                            nodeEngine,
                            executor,
                            resourceManager,
                            historyService,
                            stateIMap,
                            timestampsIMap,
                            slotsIMap,
                            runningInfoIMap,
                            server.getSeaTunnelConfig().getEngineConfig(),
                            server);
            PhysicalPlan plan =
                    PlanUtils.fromLogicalDAG(
                                    logicalDag,
                                    nodeEngine,
                                    jobInfo,
                                    System.currentTimeMillis(),
                                    executor,
                                    server.getClassLoaderService(),
                                    instance.getFlakeIdGenerator(
                                            Constant.SEATUNNEL_ID_GENERATOR_NAME),
                                    stateIMap,
                                    timestampsIMap,
                                    QueueType.BLOCKINGQUEUE,
                                    server.getSeaTunnelConfig().getEngineConfig())
                            .f0();
            ReflectionUtils.setField(
                    jobMaster, JobMaster.class, "jobImmutableInformation", jobInfo);
            ReflectionUtils.setField(jobMaster, JobMaster.class, "physicalPlan", plan);
            plan.setJobMaster(jobMaster);

            PhysicalVertex vertex = plan.getPipelineList().get(0).getPhysicalVertexList().get(0);
            PipelineLocation pipelineLoc = plan.getPipelineList().get(0).getPipelineLocation();
            TaskGroupLocation loc = vertex.getTaskGroupLocation();
            SlotProfile slot1 = new SlotProfile(nodeEngine.getThisAddress(), 1, null, "worker-1");
            SlotProfile slot2 = new SlotProfile(nodeEngine.getThisAddress(), 2, null, "worker-2");

            // Attempt 1 deploys (recording its real executionId in deployInternal), fails, and
            // is reset.
            slotsIMap.put(pipelineLoc, new HashMap<>(Map.of(loc, slot1)));
            vertex.initStateFuture();
            vertex.startPhysicalVertex();
            vertex.updateTaskState(ExecutionState.DEPLOYING);
            Long attempt1ExecutionId =
                    (Long)
                            ReflectionUtils.getField(
                                            vertex, PhysicalVertex.class, "currentExecutionId")
                                    .orElseThrow();
            assertNotNull(attempt1ExecutionId);
            if (!vertex.getExecutionState().isEndState()) {
                vertex.updateTaskState(ExecutionState.FAILED);
            }
            vertex.stopPhysicalVertex();
            vertex.reset();

            // Delayed failure arriving between reset() and replacement deploy is ignored.
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(
                            loc, ExecutionState.FAILED, "stale-attempt-1", attempt1ExecutionId));
            assertEquals(ExecutionState.CREATED, vertex.getExecutionState());
            assertEquals(Long.valueOf(-1L), stateIMap.get(PhysicalVertex.executionIdKey(loc)));
            Mockito.verify(resourceManager, Mockito.never())
                    .releaseResources(Mockito.anyLong(), Mockito.anyList());

            // Exact failover fixture across the DEPLOYING state write: makeTaskGroupDeploy()
            // persists DEPLOYING (with isRunning=false so deployInternal() has not run yet).
            // Reconstructing the master right in this window must NEVER pair DEPLOYING with the
            // previous attempt's ID, and a delayed attempt-1 report must leave both the replacement
            // vertex and slot2 intact.
            slotsIMap.put(pipelineLoc, new HashMap<>(Map.of(loc, slot2)));
            vertex.initStateFuture();
            vertex.makeTaskGroupDeploy();
            Long midDeployExecutionId = (Long) stateIMap.get(PhysicalVertex.executionIdKey(loc));
            assertNotNull(midDeployExecutionId);
            assertNotEquals(attempt1ExecutionId, midDeployExecutionId);
            assertNotEquals(Long.valueOf(-1L), midDeployExecutionId);

            PhysicalPlan restoredMidDeploy =
                    PlanUtils.fromLogicalDAG(
                                    logicalDag,
                                    nodeEngine,
                                    jobInfo,
                                    System.currentTimeMillis(),
                                    executor,
                                    server.getClassLoaderService(),
                                    instance.getFlakeIdGenerator(
                                            Constant.SEATUNNEL_ID_GENERATOR_NAME),
                                    stateIMap,
                                    timestampsIMap,
                                    QueueType.BLOCKINGQUEUE,
                                    server.getSeaTunnelConfig().getEngineConfig())
                            .f0();
            restoredMidDeploy.setJobMaster(jobMaster);
            ReflectionUtils.setField(jobMaster, JobMaster.class, "physicalPlan", restoredMidDeploy);
            PhysicalVertex midDeployVertex =
                    restoredMidDeploy.getPipelineList().get(0).getPhysicalVertexList().get(0);
            assertEquals(ExecutionState.DEPLOYING, midDeployVertex.getExecutionState());
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(
                            loc,
                            ExecutionState.FAILED,
                            "stale-during-deploying-failover",
                            attempt1ExecutionId));
            assertEquals(ExecutionState.DEPLOYING, midDeployVertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.never())
                    .releaseResources(Mockito.anyLong(), Mockito.anyList());

            // Even if DEPLOYING is observed alongside the durable reset sentinel (-1L), a restored
            // vertex must fence obsolete reports and allocate a fresh execution ID on dispatch.
            stateIMap.set(PhysicalVertex.executionIdKey(loc), -1L);
            PhysicalPlan restoredWithSentinel =
                    PlanUtils.fromLogicalDAG(
                                    logicalDag,
                                    nodeEngine,
                                    jobInfo,
                                    System.currentTimeMillis(),
                                    executor,
                                    server.getClassLoaderService(),
                                    instance.getFlakeIdGenerator(
                                            Constant.SEATUNNEL_ID_GENERATOR_NAME),
                                    stateIMap,
                                    timestampsIMap,
                                    QueueType.BLOCKINGQUEUE,
                                    server.getSeaTunnelConfig().getEngineConfig())
                            .f0();
            restoredWithSentinel.setJobMaster(jobMaster);
            ReflectionUtils.setField(
                    jobMaster, JobMaster.class, "physicalPlan", restoredWithSentinel);
            PhysicalVertex sentinelVertex =
                    restoredWithSentinel.getPipelineList().get(0).getPhysicalVertexList().get(0);
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(
                            loc,
                            ExecutionState.FAILED,
                            "stale-with-reset-sentinel",
                            attempt1ExecutionId));
            assertEquals(ExecutionState.DEPLOYING, sentinelVertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.never())
                    .releaseResources(Mockito.anyLong(), Mockito.anyList());
            long sentinelFreshId =
                    sentinelVertex.getTaskGroupImmutableInformation().getExecutionId();
            assertNotEquals(attempt1ExecutionId.longValue(), sentinelFreshId);
            assertNotEquals(-1L, sentinelFreshId);

            // Restore the pre-published attempt-2 ID and complete deployment to RUNNING on slot2.
            stateIMap.set(PhysicalVertex.executionIdKey(loc), midDeployExecutionId);
            ReflectionUtils.setField(jobMaster, JobMaster.class, "physicalPlan", plan);
            var deploy =
                    PhysicalVertex.class.getDeclaredMethod(
                            "deployInternal", java.util.function.Function.class);
            deploy.setAccessible(true);
            deploy.invoke(
                    vertex,
                    (java.util.function.Function<TaskGroupImmutableInformation, TaskDeployState>)
                            ignored -> TaskDeployState.success());
            long attempt2ExecutionId =
                    (Long)
                            ReflectionUtils.getField(
                                            vertex, PhysicalVertex.class, "currentExecutionId")
                                    .orElseThrow();
            assertEquals(midDeployExecutionId.longValue(), attempt2ExecutionId);
            assertNotEquals(attempt1ExecutionId.longValue(), attempt2ExecutionId);

            // Held stale FAILED for attempt 1 arrives while replacement attempt 2 is RUNNING: must
            // be ignored and slot2 must NOT be released.
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(
                            loc, ExecutionState.FAILED, "stale-attempt-1", attempt1ExecutionId));
            assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.never())
                    .releaseResources(Mockito.anyLong(), Mockito.anyList());

            // Rebuild the master plan from the same distributed maps. The replacement's
            // execution identity must survive losing all in-memory state in the old vertex.
            PhysicalPlan restored =
                    PlanUtils.fromLogicalDAG(
                                    logicalDag,
                                    nodeEngine,
                                    jobInfo,
                                    System.currentTimeMillis(),
                                    executor,
                                    server.getClassLoaderService(),
                                    instance.getFlakeIdGenerator(
                                            Constant.SEATUNNEL_ID_GENERATOR_NAME),
                                    stateIMap,
                                    timestampsIMap,
                                    QueueType.BLOCKINGQUEUE,
                                    server.getSeaTunnelConfig().getEngineConfig())
                            .f0();
            restored.setJobMaster(jobMaster);
            ReflectionUtils.setField(jobMaster, JobMaster.class, "physicalPlan", restored);
            vertex = restored.getPipelineList().get(0).getPhysicalVertexList().get(0);
            assertEquals(loc, vertex.getTaskGroupLocation());
            assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(
                            loc,
                            ExecutionState.FAILED,
                            "stale-after-restore",
                            attempt1ExecutionId));
            assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.never())
                    .releaseResources(Mockito.anyLong(), Mockito.anyList());

            // A takeover can observe DEPLOYING after the worker has already accepted the task.
            stateIMap.set(loc, ExecutionState.DEPLOYING);
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> activeSlots =
                    instance.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            SlotProfile allocated =
                    server.getSlotService()
                            .requestSlot(masterJobId, new ResourceProfile())
                            .getSlotProfile();
            assertNotNull(allocated);
            activeSlots.set(pipelineLoc, new HashMap<>(Map.of(loc, allocated)));
            slotsIMap.set(pipelineLoc, new HashMap<>(Map.of(loc, allocated)));
            TaskExecutionService tasks = server.getTaskExecutionService();
            try {
                assertTrue(
                        tasks.deployTask(
                                        singleTaskInfo(
                                                masterJobId,
                                                attempt2ExecutionId,
                                                loc,
                                                new TestTask(new AtomicBoolean(false), 100, false)))
                                .isSuccess());
                vertex.initStateFuture();
                vertex.restoreExecutionState();
                assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
                assertEquals(
                        attempt2ExecutionId, stateIMap.get(PhysicalVertex.executionIdKey(loc)));
            } finally {
                tasks.cancelTaskGroup(loc);
                activeSlots.delete(pipelineLoc);
                server.getSlotService().releaseSlot(masterJobId, allocated);
                slotsIMap.set(pipelineLoc, new HashMap<>(Map.of(loc, slot2)));
            }

            // Real terminal report for current attempt 2 IS accepted and releases slot2.
            jobMaster.updateTaskExecutionState(
                    new TaskExecutionState(loc, ExecutionState.FINISHED, attempt2ExecutionId));
            assertEquals(ExecutionState.FINISHED, vertex.getExecutionState());
            Mockito.verify(resourceManager, Mockito.times(1))
                    .releaseResources(Mockito.eq(masterJobId), Mockito.eq(List.of(slot2)));

            // Legacy reattachment (no persisted execution ID) still accepts live
            // task reports carrying a non-null executionId.
            PhysicalVertex reattached =
                    plan.getPipelineList().get(0).getCoordinatorVertexList().get(0);
            reattached.initStateFuture();
            reattached.startPhysicalVertex();
            reattached.updateTaskState(ExecutionState.RUNNING);
            assertTrue(
                    reattached.updateStateByExecutionService(
                            new TaskExecutionState(
                                    reattached.getTaskGroupLocation(),
                                    ExecutionState.FINISHED,
                                    9999L)));
            assertEquals(ExecutionState.FINISHED, reattached.getExecutionState());
        } finally {
            executor.shutdownNow();
            stateIMap.destroy();
            timestampsIMap.destroy();
            slotsIMap.destroy();
            runningInfoIMap.destroy();
        }
    }

    /**
     * F3: Holding job B's launcher longer than job A's lease must not block job A's lease renewals
     * or restart A, and canceling B during the hold must leak neither a child process nor capacity.
     */
    @Test
    @Timeout(30)
    void slowLaunchOfJobBDoesNotStallJobALeaseAndCancelDuringHoldLeaksNothing() throws Exception {
        long jobA = 74001L;
        long jobB = 74002L;
        long jobC = 74003L;
        TaskGroupLocation groupA = new TaskGroupLocation(jobA, 1, 1L);
        TaskGroupLocation groupB = new TaskGroupLocation(jobB, 1, 1L);
        TaskGroupLocation groupC = new TaskGroupLocation(jobC, 1, 1L);

        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        List<TaskExecutionState> reports = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(
                        call -> {
                            reports.add(call.getArgument(1));
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CompletableFuture<Long> pidA = new CompletableFuture<>();
        CompletableFuture<Long> pidC = new CompletableFuture<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq(probeKey(jobA, "jobA")), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            pidA.complete(call.getArgument(1));
                            return 1L;
                        });
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq(probeKey(jobC, "jobC")), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            pidC.complete(call.getArgument(1));
                            return 1L;
                        });

        CountDownLatch jobBLaunchEntered = new CountDownLatch(1);
        CountDownLatch releaseJobBLaunch = new CountDownLatch(1);
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(2);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);

        try (JobProcessManager manager =
                new JobProcessManager(
                        owner,
                        config,
                        stores,
                        CompletableFuture.EXECUTOR,
                        null,
                        launchingJobId -> {
                            if (launchingJobId == jobB) {
                                jobBLaunchEntered.countDown();
                                try {
                                    assertTrue(releaseJobBLaunch.await(20, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException("interrupted", e);
                                }
                            }
                        })) {
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobA,
                                            401L,
                                            groupA,
                                            new PidReportingTask(1L, probeKey(jobA, "jobA"))))
                            .isSuccess());
            long childAPid = pidA.get(15, TimeUnit.SECONDS);
            ProcessHandle handleA = ProcessHandle.of(childAPid).orElseThrow();

            Future<TaskDeployState> deployB =
                    CompletableFuture.supplyAsync(
                            () ->
                                    manager.deploy(
                                            singleTaskInfo(
                                                    jobB,
                                                    402L,
                                                    groupB,
                                                    new PidReportingTask(
                                                            2L, probeKey(jobB, "jobB")))));
            assertTrue(jobBLaunchEntered.await(15, TimeUnit.SECONDS));
            assertTrue(manager.active(groupB));

            // While B is blocked in launch, capacity is already reserved (job C is rejected), AND
            // manager lock is NOT held so job A continues renewing its lease for > 5s without exit.
            TaskDeployState rejectedWhileBStarting =
                    manager.deploy(
                            singleTaskInfo(
                                    jobC,
                                    403L,
                                    groupC,
                                    new PidReportingTask(3L, probeKey(jobC, "jobC"))));
            assertFalse(rejectedWhileBStarting.isSuccess());
            assertTrue(rejectedWhileBStarting.getThrowableMsg().contains("job-process-limit"));

            // Hold B past the 5-second max child lease window; A must keep its exact PID alive.
            TimeUnit.MILLISECONDS.sleep(5500);
            assertTrue(handleA.isAlive(), "Job A died while job B was launching");
            assertTrue(manager.active(groupA));

            // Cancel B during the hold, then release B's launcher: no leaked child or reservation.
            manager.cancel(groupB);
            releaseJobBLaunch.countDown();
            assertTrue(deployB.get(15, TimeUnit.SECONDS).isSuccess());
            await().atMost(15, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    !manager.active(groupB)
                                            && reports.stream()
                                                    .anyMatch(
                                                            s ->
                                                                    groupB.equals(
                                                                                    s
                                                                                            .getTaskGroupLocation())
                                                                            && s.getExecutionState()
                                                                                    == ExecutionState
                                                                                            .CANCELED));

            // B's slot was freed: job C can now launch cleanly while job A still keeps its PID.
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            jobC,
                                            404L,
                                            groupC,
                                            new PidReportingTask(4L, probeKey(jobC, "jobC"))))
                            .isSuccess());
            long childCPid = pidC.get(15, TimeUnit.SECONDS);
            assertNotEquals(childAPid, childCPid);
            assertTrue(handleA.isAlive());
        } finally {
            releaseJobBLaunch.countDown();
        }
    }

    @Test
    @Timeout(30)
    void blockedWriterCanQueueRequestsAndPeerRepliesTogether() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        CompletableFuture<Void> repliesQueued = new CompletableFuture<>();
        // Only the length prefix fits until the child starts reading. Its independent
        // writer can still send requests that the worker must answer on the blocked pipe.
        try (PipedInputStream toWorker = new PipedInputStream(65536);
                PipedOutputStream fromChild = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(Integer.BYTES);
                PipedOutputStream fromWorker = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(
                                serializer,
                                toWorker,
                                fromWorker,
                                repliesQueued::completeExceptionally);
                JobProcessChannel child =
                        new JobProcessChannel(
                                serializer,
                                toChild,
                                fromChild,
                                repliesQueued::completeExceptionally)) {
            worker.start(
                    (command, data) -> {
                        int index = data.readObject();
                        // Status reports are serial. The last one runs after the preceding
                        // replies have all been submitted to the writer.
                        if (index == 255) {
                            repliesQueued.complete(null);
                        }
                        return index;
                    });
            List<CompletableFuture<Integer>> requests = new ArrayList<>();
            List<CompletableFuture<Integer>> replies = new ArrayList<>();
            for (int i = 0; i < 256; i++) {
                requests.add(
                        worker.request(
                                i < 248 ? JobProcessChannel.CHECKPOINT_CALLBACK : "cancel", i));
                replies.add(child.request("status", i));
            }
            repliesQueued.get(10, TimeUnit.SECONDS);
            child.start((command, data) -> data.readObject());
            for (int i = 0; i < 256; i++) {
                assertEquals(i, requests.get(i).get(10, TimeUnit.SECONDS));
                assertEquals(i, replies.get(i).get(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    @Timeout(15)
    void threadEnumeratorDispatchesAllReadersBeforeWaitingAndDoesNotWaitForFinalNotify()
            throws Exception {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(75003L, 1, 1L), 1L, 0);
        SourceSplitEnumeratorTask<?> task = new SourceSplitEnumeratorTask<>(75003L, location, null);
        TaskExecutionContext local = Mockito.mock(TaskExecutionContext.class);
        task.setTaskExecutionContext(local);
        Map<TaskLocation, Address> readers = new LinkedHashMap<>();
        Address remote = new Address("127.0.0.1", 5801);
        for (int i = 0; i < 33; i++) {
            readers.put(
                    new TaskLocation(new TaskGroupLocation(75003L, 1, 10L + i), 10L + i, i),
                    remote);
        }
        ReflectionUtils.setField(
                task, SourceSplitEnumeratorTask.class, "taskMemberMapping", readers);
        ReflectionUtils.setField(
                task,
                SourceSplitEnumeratorTask.class,
                "enumeratorContext",
                Mockito.mock(SeaTunnelSplitEnumeratorContext.class));
        InvocationFuture<Object> delivery = Mockito.mock(InvocationFuture.class);
        AtomicInteger sent = new AtomicInteger();
        Mockito.when(
                        local.sendToMember(
                                Mockito.any(BarrierFlowOperation.class), Mockito.eq(remote)))
                .thenAnswer(
                        call -> {
                            sent.incrementAndGet();
                            return delivery;
                        });
        Mockito.when(delivery.toCompletableFuture())
                .thenAnswer(
                        call -> {
                            assertEquals(readers.size(), sent.get());
                            return delivery;
                        });
        task.triggerBarrier(Mockito.mock(Barrier.class));
        Mockito.verify(delivery, Mockito.times(readers.size())).toCompletableFuture();

        InvocationFuture<Object> notification = Mockito.mock(InvocationFuture.class);
        Mockito.when(local.sendToMaster(Mockito.any(LastCheckpointNotifyOperation.class)))
                .thenReturn(notification);
        ReflectionUtils.setField(
                task, SourceSplitEnumeratorTask.class, "currState", SeaTunnelTaskState.RUNNING);
        ReflectionUtils.setField(task, AbstractTask.class, "prepareCloseStatus", true);
        task.call();
        Mockito.verify(local).sendToMaster(Mockito.any(LastCheckpointNotifyOperation.class));
        Mockito.verifyNoInteractions(notification);
        assertEquals(
                SeaTunnelTaskState.PREPARE_CLOSE,
                ReflectionUtils.getField(task, SourceSplitEnumeratorTask.class, "currState")
                        .orElse(null));
    }

    /** A full terminal frame bypasses lifecycle permits, without consuming control capacity. */
    @Test
    @Timeout(30)
    void terminalSnapshotBypassesBlockedLifecycleAndOrdinaryHandlers() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        TaskGroupLocation group = new TaskGroupLocation(75004L, 1, 1L);
        TaskLocation task = new TaskLocation(group, 1L, 0);
        SeaTunnelMetricsContext metrics = new SeaTunnelMetricsContext();
        metrics.counter("rows").set(100);
        CountDownLatch busy = new CountDownLatch(32);
        CountDownLatch unblock = new CountDownLatch(1);
        CountDownLatch receiving = new CountDownLatch(1);
        CountDownLatch acknowledge = new CountDownLatch(1);
        try (PipedInputStream toWorker = new PipedInputStream(65536);
                PipedOutputStream upload = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(65536);
                PipedOutputStream download = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, toWorker, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, toChild, upload, e -> {})) {
            worker.start(
                    (command, data) -> {
                        if (JobProcessChannel.TERMINAL.equals(command)) {
                            Map<TaskLocation, SeaTunnelMetricsContext> sample = data.readObject();
                            Map<TaskLocation, String> names = data.readObject();
                            Map<TaskGroupLocation, Long> executions = data.readObject();
                            TaskExecutionState state = data.readObject();
                            assertEquals("sink", names.get(task));
                            assertEquals(Map.of(group, 7L), executions);
                            assertEquals(7L, state.getExecutionId());
                            assertEquals(ExecutionState.CANCELED, state.getExecutionState());
                            assertEquals(100, sample.get(task).counter("rows").getCount());
                            receiving.countDown();
                            acknowledge.await(15, TimeUnit.SECONDS);
                        } else if (!"lease".equals(command) && !"cancel".equals(command)) {
                            busy.countDown();
                            unblock.await(20, TimeUnit.SECONDS);
                        }
                        return null;
                    });
            child.start((command, input) -> null);
            List<Future<Object>> blocked = new ArrayList<>();
            blocked.add(child.request("report"));
            for (int i = 1; i < 32; i++) {
                blocked.add(child.request(i < 4 ? "event" : "invoke"));
            }
            try {
                assertTrue(busy.await(5, TimeUnit.SECONDS));
                JobProcessRunner runner =
                        Mockito.mock(JobProcessRunner.class, Mockito.CALLS_REAL_METHODS);
                ReflectionUtils.setField(runner, "channel", child);
                Future<Void> terminal =
                        CompletableFuture.runAsync(
                                () ->
                                        runner.reportMetricsSnapshot(
                                                Map.of(task, metrics),
                                                Map.of(task, "sink"),
                                                Map.of(group, 7L),
                                                new TaskExecutionState(
                                                        group, ExecutionState.CANCELED, 7L)));
                assertTrue(receiving.await(5, TimeUnit.SECONDS));
                child.request("lease").get(3, TimeUnit.SECONDS);
                child.request("cancel").get(3, TimeUnit.SECONDS);
                acknowledge.countDown();
                terminal.get(3, TimeUnit.SECONDS);
                assertTrue(blocked.stream().noneMatch(Future::isDone));
            } finally {
                acknowledge.countDown();
                unblock.countDown();
            }
            for (Future<Object> reply : blocked) {
                reply.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @Timeout(30)
    void concurrentReaderClosesLeaveCapacityForNestedMasterCalls() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        Address local = new Address("127.0.0.1", 5801);
        long job = 75002L;
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(job, 1, 1L), 1L, 0);
        CountDownLatch firstBatch = new CountDownLatch(4);
        CountDownLatch releaseMaster = new CountDownLatch(1);
        AtomicInteger closed = new AtomicInteger();
        try (PipedInputStream toWorker = new PipedInputStream(65536);
                PipedOutputStream upload = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(65536);
                PipedOutputStream download = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, toWorker, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, toChild, upload, e -> {})) {
            TaskServices services = Mockito.mock(TaskServices.class, Mockito.RETURNS_DEEP_STUBS);
            TaskExecutionService tasks = services.getTaskExecutionService();
            SourceAction<?, ?, ?> source =
                    Mockito.mock(SourceAction.class, Mockito.RETURNS_DEEP_STUBS);
            Mockito.when(source.getSource().getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
            SourceSplitEnumeratorTask<?> task =
                    new SourceSplitEnumeratorTask<>(job, enumerator, source);
            task.setTaskExecutionContext(new ProcessTaskExecutionContext(task, tasks, child));
            task.init();
            Mockito.doReturn(task).when(tasks).getTask(enumerator);
            var context = tasks.getExecutionContext(enumerator.getTaskGroupLocation());
            Mockito.doReturn(getClass().getClassLoader())
                    .when(context)
                    .getClassLoader(enumerator.getTaskID());
            // One reader keeps consuming changes while the other 17 close.
            List<TaskLocation> readers = new ArrayList<>();
            for (int i = 0; i < 18; i++) {
                TaskLocation reader = new TaskLocation(new TaskGroupLocation(job, 1, 2L), 1L, i);
                task.addTaskMemberMapping(reader, local);
                readers.add(reader);
            }
            worker.start(
                    (command, data) -> {
                        if ("member".equals(command)) {
                            return worker.invoke(data.readObject(), data.readObject()).join();
                        }
                        assertEquals("master", command);
                        CloseIdleReaderOperation close = data.readObject();
                        assertTrue(close.targetsMasterJob(job));
                        firstBatch.countDown();
                        assertTrue(releaseMaster.await(15, TimeUnit.SECONDS));
                        closed.incrementAndGet();
                        return null;
                    });
            child.start(
                    (command, data) -> {
                        assertEquals("invoke", command);
                        SourceNoMoreElementOperation op = data.readObject();
                        assertTrue(op.targetsJob(job));
                        data.readObject(); // caller address
                        op.setService(services);
                        op.run();
                        return null;
                    });

            // Each local close needs two worker handlers. Without backpressure 17 exceed 32.
            Future<List<Future<Object>>> submitted =
                    CompletableFuture.supplyAsync(
                            () -> {
                                List<Future<Object>> replies = new ArrayList<>();
                                for (TaskLocation reader : readers.subList(1, readers.size())) {
                                    replies.add(
                                            child.sendToMember(
                                                    new SourceNoMoreElementOperation(
                                                            reader, enumerator),
                                                    local));
                                }
                                return replies;
                            });
            try {
                assertTrue(firstBatch.await(10, TimeUnit.SECONDS));
                assertThrows(
                        TimeoutException.class, () -> submitted.get(200, TimeUnit.MILLISECONDS));
            } finally {
                releaseMaster.countDown();
            }
            for (Future<Object> reply : submitted.get(10, TimeUnit.SECONDS)) {
                reply.get(5, TimeUnit.SECONDS);
            }
            assertEquals(17, closed.get());
        }
    }

    /**
     * F5: (a) Two enumerators each send 33 barriers over the same 32-thread channel while unrelated
     * calls can still run. (b) Under worker-side pool saturation, LastCheckpointNotifyOperation
     * retries pre-dispatch busy rejections up to a bound and fails the task explicitly if
     * saturation persists, never stranding in PREPARE_CLOSE.
     */
    @Test
    @Timeout(30)
    void enumeratorBoundsBarrierFanoutAndNeverStrandsLastCheckpointNotify() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        Address remote = new Address("127.0.0.1", 5801);

        // Part A: 33 readers over a real JobProcessChannel (max 32 handlers) with first 16 held.
        AtomicInteger activeBarriers = new AtomicInteger();
        AtomicInteger maxActiveBarriers = new AtomicInteger();
        AtomicInteger deliveredBarriers = new AtomicInteger();
        CountDownLatch windowFilled = new CountDownLatch(16);
        CountDownLatch releaseBarriers = new CountDownLatch(1);
        try (PipedInputStream c2wIn = new PipedInputStream(1024 * 1024);
                PipedOutputStream c2wOut = new PipedOutputStream(c2wIn);
                PipedInputStream w2cIn = new PipedInputStream(1024 * 1024);
                PipedOutputStream w2cOut = new PipedOutputStream(w2cIn);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, c2wIn, w2cOut, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, w2cIn, c2wOut, e -> {})) {
            worker.start(
                    (command, data) -> {
                        if ("member".equals(command)) {
                            Operation op = data.readObject();
                            data.readObject(); // member address
                            if (op instanceof BarrierFlowOperation) {
                                int current = activeBarriers.incrementAndGet();
                                maxActiveBarriers.accumulateAndGet(current, Math::max);
                                windowFilled.countDown();
                                try {
                                    assertTrue(releaseBarriers.await(15, TimeUnit.SECONDS));
                                } finally {
                                    activeBarriers.decrementAndGet();
                                }
                                deliveredBarriers.incrementAndGet();
                                return null;
                            }
                        }
                        return null;
                    });
            child.start((command, data) -> null);

            TaskExecutionService childService = Mockito.mock(TaskExecutionService.class);

            SourceSplitEnumeratorTask<?> enumerator =
                    new SourceSplitEnumeratorTask<>(
                            75001L,
                            new TaskLocation(new TaskGroupLocation(75001L, 1, 1L), 1L, 0),
                            null);
            enumerator.setTaskExecutionContext(
                    new ProcessTaskExecutionContext(enumerator, childService, child));
            Map<TaskLocation, Address> readers = new LinkedHashMap<>();
            for (int i = 0; i < 33; i++) {
                readers.put(
                        new TaskLocation(new TaskGroupLocation(75001L, 1, 100L + i), 100L + i, i),
                        remote);
            }
            ReflectionUtils.setField(
                    enumerator, SourceSplitEnumeratorTask.class, "taskMemberMapping", readers);

            CheckpointBarrier barrier =
                    new CheckpointBarrier(
                            1L,
                            System.currentTimeMillis(),
                            CheckpointType.CHECKPOINT_TYPE,
                            new HashSet<>(),
                            new HashSet<>());
            var sendMethod =
                    SourceSplitEnumeratorTask.class.getDeclaredMethod(
                            "sendToActiveReader",
                            org.apache.seatunnel.engine.server.task.record.Barrier.class);
            sendMethod.setAccessible(true);

            Future<?> fanout =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    sendMethod.invoke(enumerator, barrier);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            assertTrue(windowFilled.await(10, TimeUnit.SECONDS));
            SourceSplitEnumeratorTask<?> sibling =
                    new SourceSplitEnumeratorTask<>(
                            75001L,
                            new TaskLocation(new TaskGroupLocation(75001L, 2, 1L), 1L, 0),
                            null);
            sibling.setTaskExecutionContext(
                    new ProcessTaskExecutionContext(sibling, childService, child));
            ReflectionUtils.setField(
                    sibling, SourceSplitEnumeratorTask.class, "taskMemberMapping", readers);
            CountDownLatch started = new CountDownLatch(1);
            Future<?> second =
                    CompletableFuture.runAsync(
                            () -> {
                                started.countDown();
                                try {
                                    sendMethod.invoke(sibling, barrier);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            TimeUnit.MILLISECONDS.sleep(200);
            // Both enumerators share one channel. Unrelated RPCs must still make progress.
            child.request("probe").get(5, TimeUnit.SECONDS);
            // A cancelled task still closes its reader and reports its final counters.
            try {
                Thread.currentThread().interrupt();
                child.request("event").join();
                child.request("report").join();
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            assertEquals(16, maxActiveBarriers.get());
            releaseBarriers.countDown();
            fanout.get(15, TimeUnit.SECONDS);
            second.get(15, TimeUnit.SECONDS);
            assertEquals(66, deliveredBarriers.get());
            assertTrue(maxActiveBarriers.get() <= 16);
        } finally {
            releaseBarriers.countDown();
        }

        // Part B: Saturate worker-side 32-thread pool during final close -> fails explicitly and
        // never transitions to PREPARE_CLOSE when saturation persists.
        CountDownLatch saturated = new CountDownLatch(32);
        CountDownLatch releaseSaturation = new CountDownLatch(1);
        try (PipedInputStream c2wIn = new PipedInputStream(1024 * 1024);
                PipedOutputStream c2wOut = new PipedOutputStream(c2wIn);
                PipedInputStream w2cIn = new PipedInputStream(1024 * 1024);
                PipedOutputStream w2cOut = new PipedOutputStream(w2cIn);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, c2wIn, w2cOut, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, w2cIn, c2wOut, e -> {})) {
            worker.start(
                    (command, data) -> {
                        if ("block".equals(command)) {
                            saturated.countDown();
                            releaseSaturation.await(15, TimeUnit.SECONDS);
                            return "done";
                        }
                        if ("master".equals(command)) {
                            Operation op = data.readObject();
                            assertTrue(op instanceof LastCheckpointNotifyOperation);
                            return null;
                        }
                        return null;
                    });
            child.start((command, data) -> null);

            List<CompletableFuture<Object>> blockers = new ArrayList<>();
            for (int i = 0; i < 32; i++) {
                blockers.add(child.request("block"));
            }
            assertTrue(saturated.await(10, TimeUnit.SECONDS));

            TaskExecutionService childService = Mockito.mock(TaskExecutionService.class);

            SourceSplitEnumeratorTask<?> enumerator =
                    new SourceSplitEnumeratorTask<>(
                            75002L,
                            new TaskLocation(new TaskGroupLocation(75002L, 1, 1L), 1L, 0),
                            null);
            enumerator.setTaskExecutionContext(
                    new ProcessTaskExecutionContext(enumerator, childService, child));
            ReflectionUtils.setField(
                    enumerator,
                    SourceSplitEnumeratorTask.class,
                    "currState",
                    SeaTunnelTaskState.RUNNING);
            ReflectionUtils.setField(enumerator, AbstractTask.class, "prepareCloseStatus", true);

            // While pool stays saturated past bounded retries, call() MUST fail with busy instead
            // of moving to PREPARE_CLOSE.
            Exception failure = assertThrows(Exception.class, enumerator::call);
            assertTrue(hasCause(failure, JobProcessBusyException.class));
            assertEquals(
                    SeaTunnelTaskState.RUNNING,
                    ReflectionUtils.getField(
                                    enumerator, SourceSplitEnumeratorTask.class, "currState")
                            .orElse(null));

            // Once saturation clears, retry succeeds and transitions cleanly to PREPARE_CLOSE.
            releaseSaturation.countDown();
            for (CompletableFuture<Object> b : blockers) {
                assertEquals("done", b.get(10, TimeUnit.SECONDS));
            }
            enumerator.call();
            assertEquals(
                    SeaTunnelTaskState.PREPARE_CLOSE,
                    ReflectionUtils.getField(
                                    enumerator, SourceSplitEnumeratorTask.class, "currState")
                            .orElse(null));
        } finally {
            releaseSaturation.countDown();
        }
    }

    /** Fail after acquiring the only permit, before the master can respond. */
    public static final class FailingRestoreTask extends SourceSeaTunnelTask<Object, SourceSplit> {
        public FailingRestoreTask(long jobId, TaskGroupLocation group) {
            super(jobId, new TaskLocation(group, 1L, 0), 0, null, Map.of());
        }

        @Override
        public void init() {
            restoreComplete = new CompletableFuture<>();
            currState = SeaTunnelTaskState.INIT;
        }

        @Override
        protected void reportTaskStatus(SeaTunnelTaskState status) {
            throw new IllegalStateException(status + " pid=" + ProcessHandle.current().pid());
        }
    }

    @Test
    void snapshotAdmissionCoversStateCreationAndReleasesOnFailure() {
        JobProcessRunner runner = Mockito.mock(JobProcessRunner.class, Mockito.CALLS_REAL_METHODS);
        Semaphore snapshots = new Semaphore(1);
        ReflectionUtils.setField(runner, "snapshots", snapshots);
        assertThrows(
                IllegalStateException.class,
                () ->
                        runner.runReaderSnapshot(
                                () -> {
                                    assertEquals(0, snapshots.availablePermits());
                                    throw new IllegalStateException("snapshot failed");
                                }));
        assertEquals(1, snapshots.availablePermits());
        runner.runReaderSnapshot(() -> assertEquals(0, snapshots.availablePermits()));
        assertEquals(1, snapshots.availablePermits());
    }

    @Test
    void restorePermitIsHeldUntilCompletionFailureOrCancellation() {
        JobProcessRunner runner = Mockito.mock(JobProcessRunner.class, Mockito.CALLS_REAL_METHODS);
        Semaphore permits = new Semaphore(1);
        ReflectionUtils.setField(runner, "restores", permits);
        TaskExecutionService tasks =
                Mockito.mock(TaskExecutionService.class, Mockito.CALLS_REAL_METHODS);
        ReflectionUtils.setField(tasks, "runner", runner);
        for (int outcome = 0; outcome < 3; outcome++) {
            CompletableFuture<Void> active = new CompletableFuture<>();
            assertTrue(tasks.tryStartProcessRestore(active));
            CompletableFuture<Void> deferred = new CompletableFuture<>();
            assertFalse(tasks.tryStartProcessRestore(deferred));
            deferred.cancel(false);
            assertEquals(0, permits.availablePermits());
            if (outcome == 0) {
                active.complete(null);
            } else if (outcome == 1) {
                active.completeExceptionally(new IOException("restore failed"));
            } else {
                active.cancel(false);
            }
            assertEquals(1, permits.availablePermits());
        }
    }

    @Test
    void failedCooperativeRestoreReleasesPermitInSameChild() throws Exception {
        long job = 71135L;
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setJobProcessHeapMb(192);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.ALL);
        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        CompletableFuture<Long> pid = new CompletableFuture<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.eq(probeKey(job, "sibling")), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            pid.complete(call.getArgument(1));
                            return 1L;
                        });
        try (JobProcessManager manager =
                new JobProcessManager(owner, config, stores, CompletableFuture.EXECUTOR, null)) {
            TaskGroupLocation sibling = new TaskGroupLocation(job, 1, 1L);
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job,
                                            1L,
                                            sibling,
                                            new PidReportingTask(1L, probeKey(job, "sibling"))))
                            .isSuccess());
            String marker = "WAITING_RESTORE pid=" + pid.get(15, TimeUnit.SECONDS);
            // Both tasks must reach WAITING_RESTORE in the JVM kept alive by the sibling.
            for (long id = 2; id <= 3; id++) {
                TaskGroupLocation group = new TaskGroupLocation(job, 1, id);
                assertTrue(
                        manager.deploy(
                                        singleTaskInfo(
                                                job, id, group, new FailingRestoreTask(job, group)))
                                .isSuccess());
                Mockito.verify(owner, Mockito.timeout(10000))
                        .notifyTaskStatusToMaster(
                                Mockito.eq(group),
                                Mockito.argThat(
                                        state ->
                                                state.getExecutionState() == ExecutionState.FAILED
                                                        && state.getThrowableMsg()
                                                                .contains(marker)));
            }
        }
    }

    @Test
    void jobHeapRespectsWorkerAndCgroupLimitsWithoutChangingDefaults() {
        EngineConfig config = new EngineConfig();
        String key = "job.process.heap.mb";
        assertEquals(512, JobProcessManager.jobHeapMb(config, Map.of()));
        assertEquals(192, JobProcessManager.jobHeapMb(config, Map.of(key, 192)));
        assertThrows(
                IllegalArgumentException.class,
                () -> JobProcessManager.jobHeapMb(config, Map.of(key, 513)));
        config.setJobProcessMaxHeapMb(1024);
        assertEquals(1024, JobProcessManager.jobHeapMb(config, Map.of(key, "1024")));
        assertEquals(512, JobProcessManager.jobHeapMb(config, Map.of()));
        for (Object value : List.of(0, -1, 1025, "2g", 1.5, 4294967297L)) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> JobProcessManager.jobHeapMb(config, Map.of(key, value)));
        }
        config.setJobProcessLimit(1);
        config.setJobProcessCpuMillis(500);
        config.setJobProcessCgroupRoot("/sys/fs/cgroup/jobs");
        config.setJobProcessMemoryMb(1024);
        assertThrows(IllegalArgumentException.class, () -> JobProcessCgroup.from(config));
        config.setJobProcessMaxHeapMb(256);
        assertThrows(IllegalArgumentException.class, config::jobProcessHeapLimitMb);
    }

    // Keep Hazelcast's transport independently controllable from the Worker's local timeout.
    private static InvocationBuilder metricsRequest(CompletionStage<?> transport) {
        InvocationFuture<Object> rpc = Mockito.mock(InvocationFuture.class);
        Mockito.doAnswer(
                        call -> {
                            transport.whenComplete(call.getArgument(0));
                            return rpc;
                        })
                .when(rpc)
                .whenComplete(Mockito.any());
        InvocationBuilder request = Mockito.mock(InvocationBuilder.class);
        Mockito.doReturn(rpc).when(request).invoke();
        return request;
    }

    private static void expireBackup(JobProcessMetrics.Backup backup) {
        CompletionStage<?> result =
                (CompletionStage<?>) ReflectionUtils.getField(backup, "result").get();
        assertTrue(
                result.toCompletableFuture()
                        .completeExceptionally(new TimeoutException("local timeout")));
    }

    // Inject a periodic frame with more active executions than sampled groups. The PID probes
    // used to exercise real JVM teardown do not produce counters themselves.
    private static void reportPeriodic(
            Object child, Map<TaskGroupLocation, Long> executions, TaskLocation... samples)
            throws IOException {
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = new HashMap<>();
        Map<TaskLocation, String> names = new HashMap<>();
        for (TaskLocation task : samples) {
            snapshot.put(task, new SeaTunnelMetricsContext());
            names.put(task, "probe");
        }
        ObjectDataInput input = Mockito.mock(ObjectDataInput.class);
        Mockito.doReturn(snapshot, names, executions, null).when(input).readObject();
        ReflectionUtils.invoke(
                child,
                "handle",
                new Class<?>[] {String.class, ObjectDataInput.class},
                new Object[] {"report", input});
    }

    private static void runMetricsBatch(
            Runnable queued,
            Set<TaskLocation> expected,
            CompletableFuture<Void> reply,
            JobProcessMetrics.Backup expireDuringPreparation) {
        InvocationBuilder request = metricsRequest(reply);
        try (MockedStatic<JobProcessManager> worker = Mockito.mockStatic(JobProcessManager.class)) {
            worker.when(() -> JobProcessManager.prepareMetrics(Mockito.any(), Mockito.anyMap()))
                    .thenAnswer(
                            call -> {
                                Map<TaskLocation, SeaTunnelMetricsContext> batch =
                                        call.getArgument(1);
                                assertEquals(expected, batch.keySet());
                                if (expireDuringPreparation != null) {
                                    expireBackup(expireDuringPreparation);
                                }
                                return request;
                            });
            queued.run();
            worker.verify(() -> JobProcessManager.prepareMetrics(Mockito.any(), Mockito.anyMap()));
            Mockito.verify(request, Mockito.times(expireDuringPreparation == null ? 1 : 0))
                    .invoke();
        }
    }

    /** Only executions included in the dispatched RPC wait for its completion. */
    @Test
    void concurrentCancellationReleasesGroupsBeforeMasterBackupAndSurvivesExit() throws Exception {
        long job = 71138L;
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(1);
        config.setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        TaskExecutionService owner = Mockito.mock(TaskExecutionService.class);
        Mockito.when(owner.getNodeEngine())
                .thenReturn(server.getTaskExecutionService().getNodeEngine());
        EngineStateStores stores =
                Mockito.mock(EngineStateStores.class, Mockito.RETURNS_DEEP_STUBS);
        List<Long> pids = new CopyOnWriteArrayList<>();
        Mockito.when(
                        stores.errorHandlerCounterStore()
                                .addAndGet(Mockito.anyString(), Mockito.anyLong()))
                .thenAnswer(
                        call -> {
                            pids.add(call.getArgument(1));
                            return 1L;
                        });
        List<Long> notifications = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(
                        call -> {
                            TaskExecutionState state = call.getArgument(1);
                            assertEquals(ExecutionState.CANCELED, state.getExecutionState());
                            notifications.add(state.getExecutionId());
                            return null;
                        })
                .when(owner)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
        CompletableFuture<Void> remote = new CompletableFuture<>();
        AtomicBoolean rejectOnce = new AtomicBoolean();
        Thread caller = Thread.currentThread();
        AtomicBoolean capture = new AtomicBoolean();
        List<Runnable> queued = new ArrayList<>();
        try (JobProcessManager manager =
                new JobProcessManager(
                        owner,
                        config,
                        stores,
                        command -> {
                            if (Thread.currentThread() == caller && capture.get()) {
                                queued.add(command);
                                return;
                            }
                            if (rejectOnce.compareAndSet(true, false)) {
                                throw new RejectedExecutionException(
                                        "transient status submission rejection");
                            }
                            CompletableFuture.EXECUTOR.execute(command);
                        },
                        null)) {
            List<TaskGroupLocation> groups = new ArrayList<>();
            for (long id = 1; id <= 9; id++) {
                TaskGroupLocation group = new TaskGroupLocation(job, 1, id);
                groups.add(group);
                assertTrue(
                        manager.deploy(
                                        singleTaskInfo(
                                                job,
                                                id,
                                                group,
                                                new PidReportingTask(
                                                        id, probeKey(job, "pid-" + id))))
                                .isSuccess());
            }
            assertEquals(9, pids.size());
            assertEquals(1, new HashSet<>(pids).size());
            Object child;
            synchronized (manager) {
                Map<?, ?> processes =
                        (Map<?, ?>) ReflectionUtils.getField(manager, "jobProcesses").get();
                child = ReflectionUtils.getField(processes.get(job), "child").get();
            }
            Map<TaskGroupLocation, Long> executions = new HashMap<>();
            for (int i = 0; i < groups.size(); i++) {
                executions.put(groups.get(i), i + 1L);
            }
            TaskLocation first = new TaskLocation(groups.get(0), 1L, 0);
            TaskLocation second = new TaskLocation(groups.get(1), 2L, 0);
            TaskLocation third = new TaskLocation(groups.get(2), 3L, 0);
            TaskLocation fifth = new TaskLocation(groups.get(4), 5L, 0);
            capture.set(true);
            // An earlier write for 5 times out locally. Its late success releases only the
            // transport slot. Neither the next unsent batch nor a successful one may include 5.
            reportPeriodic(child, executions, fifth);
            JobProcessMetrics.Live live =
                    (JobProcessMetrics.Live) ReflectionUtils.getField(child, "liveMetrics").get();
            JobProcessMetrics.Backup initial =
                    (JobProcessMetrics.Backup) ReflectionUtils.getField(live, "periodic").get();
            CompletableFuture<Void> late = new CompletableFuture<>();
            runMetricsBatch(queued.remove(0), Set.of(fifth), late, null);
            expireBackup(initial);
            assertFalse(late.isDone());
            reportPeriodic(child, executions, first);
            assertTrue(queued.isEmpty());
            late.complete(null);
            assertTrue(initial.uncertain());

            reportPeriodic(child, executions, first, fifth);
            JobProcessMetrics.Backup expired =
                    (JobProcessMetrics.Backup) ReflectionUtils.getField(live, "periodic").get();
            runMetricsBatch(queued.remove(0), Set.of(first), remote, expired);
            assertFalse(expired.uncertain());
            reportPeriodic(child, executions, first, second, third, fifth);
            capture.set(false);
            assertEquals(1, queued.size());

            // The third execution finishes before dispatch. It must not wait or be sent later.
            manager.cancel(groups.get(2));
            await().atMost(10, TimeUnit.SECONDS).until(() -> notifications.equals(List.of(3L)));
            // Refill that slot before the queued send, preserving eight concurrent cancels.
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job,
                                            103L,
                                            groups.get(2),
                                            new PidReportingTask(3L, probeKey(job, "replacement"))))
                            .isSuccess());
            assertEquals(pids.get(0), pids.get(9));
            runMetricsBatch(queued.remove(0), Set.of(first, second), remote, null);
            // A coalesced local tick must not make execution 4 depend on the outstanding RPC.
            capture.set(true);
            reportPeriodic(child, executions, new TaskLocation(groups.get(3), 4L, 0));
            capture.set(false);
            assertTrue(queued.isEmpty());
            groups.subList(0, 8).forEach(manager::cancel);
            await().atMost(15, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    groups.subList(0, 8).stream().noneMatch(manager::active)
                                            && notifications.size() == 7);
            assertTrue(manager.active(groups.get(8)));
            assertEquals(Long.valueOf(1L), manager.pendingTerminalExecution(groups.get(0)));
            assertTrue(ProcessHandle.of(pids.get(0)).map(ProcessHandle::isAlive).orElse(false));
            assertEquals(Set.of(3L, 4L, 5L, 6L, 7L, 8L, 103L), new HashSet<>(notifications));

            // Reuse the same location before the old execution can deliver its status.
            assertTrue(
                    manager.deploy(
                                    singleTaskInfo(
                                            job,
                                            101L,
                                            groups.get(0),
                                            new PidReportingTask(1L, probeKey(job, "retry"))))
                            .isSuccess());
            assertEquals(pids.get(0), pids.get(10));
            assertNull(manager.pendingTerminalExecution(groups.get(0)));
            manager.cancel(groups.get(0));
            await().atMost(10, TimeUnit.SECONDS).until(() -> !manager.active(groups.get(0)));
            manager.cancel(groups.get(8));
            await().atMost(15, TimeUnit.SECONDS).until(() -> !manager.active(groups.get(8)));
            assertFalse(ProcessHandle.of(pids.get(0)).map(ProcessHandle::isAlive).orElse(false));
            await().atMost(10, TimeUnit.SECONDS).until(() -> notifications.size() == 9);
            assertEquals(
                    Set.of(3L, 4L, 5L, 6L, 7L, 8L, 9L, 101L, 103L), new HashSet<>(notifications));
            assertEquals(Long.valueOf(2L), manager.pendingTerminalExecution(groups.get(1)));
            rejectOnce.set(true);
            remote.complete(null);
            await().atMost(10, TimeUnit.SECONDS).until(() -> notifications.size() == 11);
            assertFalse(rejectOnce.get());
            await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> manager.pendingTerminalExecution(groups.get(1)) == null);
            assertEquals(
                    Set.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 101L, 103L),
                    new HashSet<>(notifications));
        } finally {
            remote.complete(null);
        }
    }

    /** The timeout task need not have fired when preparation resumes at the deadline. */
    @ParameterizedTest
    @CsvSource({"-1,1", "0,0", "1,0"})
    void metricsDeadlineIsCheckedAfterWaitingForRegistry(long offsetNanos, int writes)
            throws Exception {
        AtomicLong now = new AtomicLong();
        JobProcessMetrics.Backup backup = new JobProcessMetrics.Backup(now::get);
        InvocationBuilder request = metricsRequest(CompletableFuture.completedFuture(null));
        Object registry = new Object();
        CountDownLatch started = new CountDownLatch(1);
        Supplier<InvocationBuilder> prepare =
                () -> {
                    started.countDown();
                    synchronized (registry) {
                        return request;
                    }
                };
        Future<Void> task;
        synchronized (registry) {
            task = CompletableFuture.runAsync(() -> backup.send(Runnable::run, prepare, false));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            now.set(TimeUnit.SECONDS.toNanos(55) + offsetNanos);
        }
        task.get(5, TimeUnit.SECONDS);
        Mockito.verify(request, Mockito.times(writes)).invoke();
        assertFalse(backup.uncertain());
    }

    @ParameterizedTest
    @CsvSource({"54,2", "55,1"})
    void terminalRetryCannotResetTheOriginalDeadline(int rejectAtSeconds, int expectedAttempts) {
        AtomicLong now = new AtomicLong();
        JobProcessMetrics.Backup backup = new JobProcessMetrics.Backup(now::get);
        AtomicInteger attempts = new AtomicInteger();
        InvocationBuilder request = metricsRequest(CompletableFuture.completedFuture(null));
        backup.send(
                Runnable::run,
                () -> {
                    if (attempts.incrementAndGet() == 1) {
                        now.set(TimeUnit.SECONDS.toNanos(rejectAtSeconds));
                        throw new RejectedExecutionException("before invocation");
                    }
                    now.addAndGet(TimeUnit.SECONDS.toNanos(2));
                    return request;
                },
                true);
        assertEquals(expectedAttempts, attempts.get());
        Mockito.verify(request, Mockito.never()).invoke();
        assertFalse(backup.uncertain());
    }

    @Test
    void rejectedCallIdDoesNotFenceLaterBackups() {
        JobProcessMetrics.Live live = new JobProcessMetrics.Live();
        JobProcessMetrics.Backup first = live.reservePeriodic();
        InvocationBuilder request = Mockito.mock(InvocationBuilder.class);
        Mockito.doThrow(new HazelcastOverloadException("no call ID")).when(request).invoke();
        first.send(Runnable::run, () -> request, false);
        assertFalse(first.uncertain());
        JobProcessMetrics.Backup next = live.reservePeriodic();
        assertNotNull(next);
        InvocationBuilder admitted = metricsRequest(CompletableFuture.completedFuture(null));
        next.send(Runnable::run, () -> admitted, false);
        Mockito.verify(admitted).invoke();
    }

    @Test
    void synchronousFailureInsideInvokeCannotBeRetried() {
        JobProcessMetrics.Backup backup = new JobProcessMetrics.Backup();
        InvocationBuilder request = Mockito.mock(InvocationBuilder.class);
        Mockito.doThrow(new RejectedExecutionException("unknown write outcome"))
                .when(request)
                .invoke();
        backup.send(Runnable::run, () -> request, true);
        Mockito.verify(request).invoke();
        assertTrue(backup.uncertain());
    }

    @Test
    void lateTerminalReplyCannotNotifyTwiceOrReleaseAnotherPermit() {
        JobProcessMetrics metrics = new JobProcessMetrics();
        TaskGroupLocation group = new TaskGroupLocation(76006L, 1, 1L);
        JobProcessMetrics.Terminal terminal =
                new JobProcessMetrics.Terminal(null, new JobProcessMetrics.Group(), false);
        JobProcessMetrics.Backup backup =
                (JobProcessMetrics.Backup) ReflectionUtils.getField(terminal, "backup").get();
        Semaphore pending = (Semaphore) ReflectionUtils.getField(metrics, "pending").get();
        int capacity = pending.availablePermits();
        CompletableFuture<Void> reply = new CompletableFuture<>();
        InvocationBuilder request = metricsRequest(reply);
        AtomicInteger notifications = new AtomicInteger();
        metrics.deliver(
                terminal, group, Runnable::run, () -> request, notifications::incrementAndGet);
        Mockito.verify(request).invoke();
        assertEquals(capacity - 1, pending.availablePermits());
        expireBackup(backup);
        assertFalse(reply.isDone());
        assertEquals(0, notifications.get());
        terminal.fenced.complete(null);
        assertEquals(1, notifications.get());
        assertEquals(capacity, pending.availablePermits());
        reply.complete(null);
        assertEquals(1, notifications.get());
        assertTrue(backup.uncertain());
        assertEquals(capacity, pending.availablePermits());
    }

    /** A final value is visible before remote delivery and remains immutable through late ticks. */
    @Test
    void sealedMetricsWaitForPriorSendAndRetryOnlyBeforeDispatch() {
        JobProcessMetrics metrics = new JobProcessMetrics();
        JobProcessMetrics.Live live = new JobProcessMetrics.Live();
        TaskGroupLocation group = new TaskGroupLocation(76004L, 1, 1L);
        TaskLocation task = new TaskLocation(group, 1L, 0);
        SeaTunnelMetricsContext old = new SeaTunnelMetricsContext();
        old.counter("rows").set(90);
        SeaTunnelMetricsContext latest = new SeaTunnelMetricsContext();
        latest.counter("rows").set(100);
        JobProcessMetrics.Report late = live.beginReport();
        late.group(Map.of(task, old), Map.of(task, "old"));
        JobProcessMetrics.Backup prior = live.reservePeriodic();
        assertNull(live.reservePeriodic());
        JobProcessMetrics.Report terminal = JobProcessMetrics.Report.terminal();
        terminal.group(Map.of(task, latest), Map.of(task, "final"));
        JobProcessMetrics.Group frozen = metrics.seal(live, group, terminal, ignored -> true);
        JobProcessMetrics.Terminal receipt = new JobProcessMetrics.Terminal(prior, frozen, false);
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger notified = new AtomicInteger();
        CompletableFuture<Void> ack = new CompletableFuture<>();
        metrics.deliver(
                receipt,
                group,
                Runnable::run,
                () -> {
                    if (attempts.incrementAndGet() == 1) {
                        throw new RejectedExecutionException("old Master rejected before dispatch");
                    }
                    return metricsRequest(ack);
                },
                notified::incrementAndGet);
        receipt.fenced.complete(null);
        assertEquals(0, attempts.get());
        assertTrue(metrics.publish(live, late, ignored -> true));
        assertTrue(late.forMaster(Map.of(task, old)).isEmpty());
        assertEquals(
                100,
                metrics.snapshot(Stream.of(live))
                        .iterator()
                        .next()
                        .snapshot()
                        .get(task)
                        .counter("rows")
                        .getCount());
        prior.finish(null);
        assertEquals(2, attempts.get());
        assertEquals(0, notified.get());
        ack.complete(null);
        assertEquals(1, notified.get());
        metrics.remove(group, live);
        assertFalse(metrics.current(live, group, frozen));
        JobProcessMetrics.Report next = live.beginReport();
        next.group(Map.of(task, old), Map.of(task, "next"));
        JobProcessMetrics.Group replacement = metrics.seal(live, group, next, ignored -> true);
        metrics.rollback(live, group, frozen);
        assertTrue(metrics.current(live, group, replacement));
        assertEquals(replacement, metrics.seal(live, group, null, ignored -> true));
        metrics.rollback(live, group, replacement);
        assertTrue(metrics.snapshot(Stream.of(live)).isEmpty());
    }

    /** A rejection from an already dispatched RPC is not proof that the Master skipped it. */
    @ParameterizedTest
    @CsvSource({"before,1", "after,0", "timeout,0", "late,0"})
    void periodicFailureOnlyFencesItsOwnExecution(String failure, int expectedSends) {
        JobProcessMetrics metrics = new JobProcessMetrics();
        JobProcessMetrics.Live live = new JobProcessMetrics.Live();
        TaskGroupLocation group = new TaskGroupLocation(76005L, 1, 1L);
        TaskLocation task = new TaskLocation(group, 1L, 0);
        JobProcessMetrics.Backup prior = live.reservePeriodic();
        JobProcessMetrics.Report report = JobProcessMetrics.Report.terminal();
        SeaTunnelMetricsContext finalMetrics = new SeaTunnelMetricsContext();
        finalMetrics.counter("rows").set(100);
        report.group(Map.of(task, finalMetrics), Map.of(task, "final"));
        JobProcessMetrics.Group sample = metrics.seal(live, group, report, ignored -> true);
        JobProcessMetrics.Terminal receipt = new JobProcessMetrics.Terminal(prior, sample, false);
        AtomicInteger sends = new AtomicInteger();
        AtomicInteger notified = new AtomicInteger();
        metrics.deliver(
                receipt,
                group,
                Runnable::run,
                () -> {
                    sends.incrementAndGet();
                    return metricsRequest(CompletableFuture.completedFuture(null));
                },
                notified::incrementAndGet);
        // A sibling with a real final sample must be backed up before the older RPC resolves.
        TaskGroupLocation sibling = new TaskGroupLocation(76005L, 1, 2L);
        TaskLocation other = new TaskLocation(sibling, 2L, 0);
        JobProcessMetrics.Report second = JobProcessMetrics.Report.terminal();
        second.group(Map.of(other, new SeaTunnelMetricsContext()), Map.of(other, "sibling"));
        JobProcessMetrics.Group otherSample = metrics.seal(live, sibling, second, ignored -> true);
        JobProcessMetrics.Terminal independent =
                new JobProcessMetrics.Terminal(null, otherSample, false);
        AtomicInteger siblingSends = new AtomicInteger();
        AtomicInteger siblingNotifications = new AtomicInteger();
        metrics.deliver(
                independent,
                sibling,
                Runnable::run,
                () -> {
                    siblingSends.incrementAndGet();
                    return metricsRequest(CompletableFuture.completedFuture(null));
                },
                siblingNotifications::incrementAndGet);
        independent.fenced.complete(null);
        assertEquals(1, siblingSends.get());
        assertEquals(1, siblingNotifications.get());
        assertEquals(0, sends.get());

        CompletableFuture<Void> transport = new CompletableFuture<>();
        prior.send(
                Runnable::run,
                () -> {
                    if ("before".equals(failure)) {
                        throw new RejectedExecutionException("not submitted");
                    }
                    return metricsRequest(transport);
                },
                false);
        if ("late".equals(failure)) {
            expireBackup(prior);
            transport.complete(null);
        } else if ("after".equals(failure)) {
            transport.completeExceptionally(new RejectedExecutionException("remote rejection"));
        } else if ("timeout".equals(failure)) {
            transport.completeExceptionally(new TimeoutException("unknown remote outcome"));
        }
        assertEquals(100, sample.snapshot().get(task).counter("rows").getCount());
        assertEquals(expectedSends == 0, prior.uncertain());
        assertEquals(expectedSends, sends.get());
        assertEquals(0, notified.get());
        receipt.fenced.complete(null);
        assertEquals(1, notified.get());
        assertEquals(Set.of(sample, otherSample), new HashSet<>(metrics.snapshot(Stream.empty())));
    }

    @Test
    void processMetricsFenceOldReportsAndClearBothViewsOnReplacement() {
        JobProcessMetrics metrics = new JobProcessMetrics();
        JobProcessMetrics.Live live = new JobProcessMetrics.Live();
        TaskGroupLocation group = new TaskGroupLocation(76001L, 1, 1L);
        TaskLocation task = new TaskLocation(group, 1L, 0);
        SeaTunnelMetricsContext old = Mockito.mock(SeaTunnelMetricsContext.class);
        SeaTunnelMetricsContext current = Mockito.mock(SeaTunnelMetricsContext.class);
        // A periodic report has started but cannot stand in for the last task's report
        // until its counters are actually available to the worker's history query.
        JobProcessMetrics.Report terminal = live.beginReport();
        JobProcessMetrics.Report periodic = live.beginReport();
        terminal.group(Map.of(task, current), Map.of(task, "terminal"));
        assertTrue(metrics.publish(live, terminal, ignored -> true));
        assertEquals(1, metrics.snapshot(Stream.empty()).size());
        periodic.group(Map.of(task, current), Map.of(task, "periodic"));
        assertTrue(metrics.publish(live, periodic, ignored -> true));

        JobProcessMetrics.Report slow = live.beginReport();
        JobProcessMetrics.Report latest = live.beginReport();
        latest.group(Map.of(task, current), Map.of(task, "current"));
        assertTrue(metrics.publish(live, latest, ignored -> true));
        slow.group(Map.of(task, old), Map.of(task, "old"));
        assertFalse(metrics.publish(live, slow, ignored -> true));

        // The live and retained views must export one copy, including the matching task name.
        MetricDescriptor descriptor = Mockito.mock(MetricDescriptor.class, Mockito.RETURNS_SELF);
        MetricsCollectionContext context = Mockito.mock(MetricsCollectionContext.class);
        metrics.snapshot(Stream.of(live)).forEach(g -> g.provideMetrics(descriptor, context));
        Mockito.verify(current).provideDynamicMetrics(descriptor, context);
        Mockito.verify(descriptor).withTag(MetricTags.TASK_NAME, "current");
        Mockito.verifyNoInteractions(old);
        assertEquals(1, metrics.snapshot(Stream.empty()).size());

        // Clean while grouping outside the lock, then reuse the location in the same JVM.
        JobProcessMetrics.Report inFlight = live.beginReport();
        JobProcessMetrics.Report alsoInFlight = live.beginReport();
        metrics.remove(group, live);
        assertTrue(metrics.snapshot(Stream.of(live)).isEmpty());
        TaskLocation sibling = new TaskLocation(new TaskGroupLocation(76001L, 1, 2L), 2L, 0);
        Map<TaskLocation, SeaTunnelMetricsContext> incoming = Map.of(task, old, sibling, current);
        for (JobProcessMetrics.Report report : List.of(inFlight, alsoInFlight)) {
            report.group(incoming, Map.of(task, "old", sibling, "sibling"));
            assertTrue(metrics.publish(live, report, ignored -> true));
            assertEquals(Map.of(sibling, current), report.forMaster(incoming));
            assertEquals(1, metrics.snapshot(Stream.of(live)).size());
        }
        metrics.remove(sibling.getTaskGroupLocation(), live);
        assertTrue(metrics.snapshot(Stream.of(live)).isEmpty());
        JobProcessMetrics.Report replacement = live.beginReport();
        replacement.group(Map.of(task, current), Map.of(task, "replacement"));
        metrics.publish(live, replacement, ignored -> true);
        assertEquals(1, metrics.snapshot(Stream.empty()).size());
        metrics.remove(group, null);
        assertTrue(metrics.snapshot(Stream.empty()).isEmpty());
    }

    @Test
    void processMetricsEvictExitedGroupsBeforeLiveGroups() {
        JobProcessMetrics metrics = new JobProcessMetrics();
        JobProcessMetrics.Live active = new JobProcessMetrics.Live();
        JobProcessMetrics.Live exited = new JobProcessMetrics.Live();
        SeaTunnelMetricsContext value = new SeaTunnelMetricsContext();
        TaskLocation first = new TaskLocation(new TaskGroupLocation(1L, 1, 1L), 1L, 0);
        TaskLocation second = new TaskLocation(new TaskGroupLocation(2L, 1, 1L), 1L, 0);
        JobProcessMetrics.Report report = active.beginReport();
        report.group(Map.of(first, value), Map.of(first, "first"));
        metrics.publish(active, report, ignored -> true);
        report = exited.beginReport();
        report.group(Map.of(second, value), Map.of(second, "second"));
        metrics.publish(exited, report, ignored -> true);

        JobProcessMetrics.Live many = new JobProcessMetrics.Live();
        report = many.beginReport();
        for (int i = 1; i <= 4095; i++) {
            TaskLocation task = new TaskLocation(new TaskGroupLocation(3L, 1, i), i, 0);
            report.group(Map.of(task, value), Map.of(task, "live"));
        }
        metrics.publish(many, report, group -> group.getJobId() != 2L);
        assertEquals(4096, metrics.snapshot(Stream.empty()).size());
        // Pure FIFO would drop the first, still-live group and expose 4097 entries here.
        assertEquals(4096, metrics.snapshot(Stream.of(active, many)).size());
        JobProcessMetrics.Live extra = new JobProcessMetrics.Live();
        report = extra.beginReport();
        report.group(Map.of(second, value), Map.of(second, "restart"));
        metrics.publish(extra, report, ignored -> true);
        assertEquals(4096, metrics.snapshot(Stream.empty()).size());
        assertEquals(4097, metrics.snapshot(Stream.of(active, many, extra)).size());
    }

    /**
     * F6: A short batch job (shorter than job-metrics-backup-interval) in process mode must retain
     * its final source and sink counters in JobHistoryService after the child exits, matching
     * thread mode with no double counting across pipelines or retries.
     */
    @Test
    @Timeout(60)
    void finishedBatchJobRetainsFinalWorkerMetricsMatchingThreadMode() throws Exception {
        // Thread-mode baseline (jobProcessLimit = 0).
        long threadJobId =
                instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
        runBatchJobToCompletion(threadJobId, "batch_fake_to_console.conf");
        JobMetrics threadMetrics =
                server.getCoordinatorService().getJobHistoryService().getJobMetrics(threadJobId);
        long threadSourceCount = sumMetric(threadMetrics, SOURCE_RECEIVED_COUNT);
        long threadSinkCount = sumMetric(threadMetrics, SINK_WRITE_COUNT);
        assertTrue(threadSourceCount > 0, "Expected positive source count in thread mode");
        assertEquals(threadSourceCount, threadSinkCount);

        // Process-mode run with 60s backup interval (much longer than job runtime).
        EngineConfig processConfig = new EngineConfig();
        processConfig.setJobProcessLimit(2);
        processConfig.setJobMetricsBackupInterval(60);
        TaskExecutionService executionService = server.getTaskExecutionService();
        try (JobProcessManager manager =
                new JobProcessManager(
                        executionService,
                        processConfig,
                        server.getEngineContext().getStateStores(),
                        CompletableFuture.EXECUTOR,
                        null)) {
            ReflectionUtils.setField(
                    executionService, TaskExecutionService.class, "processes", manager);
            try {
                long processJobId =
                        instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
                runBatchJobToCompletion(processJobId, "batch_fake_to_console.conf");
                JobMetrics processMetrics =
                        server.getCoordinatorService()
                                .getJobHistoryService()
                                .getJobMetrics(processJobId);
                long processSourceCount = sumMetric(processMetrics, SOURCE_RECEIVED_COUNT);
                long processSinkCount = sumMetric(processMetrics, SINK_WRITE_COUNT);
                assertEquals(threadSourceCount, processSourceCount);
                assertEquals(threadSinkCount, processSinkCount);

                // Run a second batch job on the same manager to confirm clean() removed prior
                // retained metrics and there is no double counting.
                long secondProcessJobId =
                        instance.getFlakeIdGenerator(Constant.SEATUNNEL_ID_GENERATOR_NAME).newId();
                runBatchJobToCompletion(secondProcessJobId, "batch_fake_to_console.conf");
                JobMetrics secondMetrics =
                        server.getCoordinatorService()
                                .getJobHistoryService()
                                .getJobMetrics(secondProcessJobId);
                assertEquals(threadSourceCount, sumMetric(secondMetrics, SOURCE_RECEIVED_COUNT));
                assertEquals(threadSinkCount, sumMetric(secondMetrics, SINK_WRITE_COUNT));
            } finally {
                ReflectionUtils.setField(
                        executionService, TaskExecutionService.class, "processes", null);
            }
        }
    }

    private void runBatchJobToCompletion(long jobId, String confPath) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(confPath, Long.toString(jobId), jobId);
        JobImmutableInformation jobInfo =
                new JobImmutableInformation(
                        jobId,
                        "batch-metrics-" + jobId,
                        false,
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data data = nodeEngine.getSerializationService().toData(jobInfo);
        PassiveCompletableFuture<Void> submitted =
                server.getCoordinatorService().submitJob(jobId, data, false);
        submitted.join();
        await().atMost(30, TimeUnit.SECONDS)
                .until(
                        () ->
                                server.getCoordinatorService().getJobStatus(jobId)
                                        == JobStatus.FINISHED);
    }

    private static long sumMetric(JobMetrics metrics, String name) {
        long total = 0L;
        for (Measurement measurement : metrics.get(name)) {
            total += ((Number) measurement.value()).longValue();
        }
        return total;
    }

    private static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
        Throwable cursor = error;
        while (cursor != null) {
            if (type.isInstance(cursor)) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private TaskGroupImmutableInformation singleTaskInfo(
            long jobId, long executionId, TaskGroupLocation group, Task task) {
        return new TaskGroupImmutableInformation(
                jobId,
                executionId,
                TaskGroupType.DEFAULT,
                group,
                "regression-" + executionId,
                List.of(nodeEngine.getSerializationService().toData(task)),
                List.of(emptySet()),
                List.of(emptySet()));
    }
}
