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

import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.server.TaskExecutionService.TaskGroupExecutionTracker;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointBarrierTriggerOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.BlockTask;
import org.apache.seatunnel.engine.server.execution.ExceptionTestTask;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.FixedCallTestTimeTask;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.StopTimeTestTask;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskCallTimer;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskTracker;
import org.apache.seatunnel.engine.server.execution.TestTask;
import org.apache.seatunnel.engine.server.execution.WorkerJobTable;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.flow.SinkFlowLifeCycle;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.record.Barrier;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.NonNull;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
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
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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

    private static final long LIFECYCLE_TIMEOUT_SECONDS = 10;
    private static final int DELAYED_WORKER_NUMBER = 2;
    private static final long CANCEL_HOOK_TIMEOUT_SECONDS = 30;
    private static final long FLUSH_INTERVAL_MS = TimeUnit.SECONDS.toMillis(1);
    // Tests that inspect ownership should not depend on a timer firing during the assertion.
    private static final long PENDING_TIMER_INTERVAL_MS = TimeUnit.MINUTES.toMillis(1);
    private static final long FIRST_TICK_INTERVAL_MS = 1L;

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
        return taskExecutionService.deployLocalTask(
                newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), taskGroup), null);
    }

    /**
     * A task can fail or be cancelled while another blocking worker has not yet been scheduled.
     * Cancellation before worker entry must release the startup latch and account for that task so
     * deployment and the final result both return.
     */
    @ParameterizedTest
    @EnumSource(
            value = ExecutionState.class,
            names = {"FAILED", "CANCELED"})
    public void testBlockingDeploymentCompletesAfterEarlyFailureOrCancellation(
            ExecutionState expectedState) throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ExecutorService originalExecutor = getField(service, "executorService");
        CountDownLatch failFirstTask = new CountDownLatch(1);
        CountDownLatch firstTaskClosed = new CountDownLatch(1);
        CountDownLatch startSecondWorker = new CountDownLatch(1);
        CountDownLatch workersSubmitted = new CountDownLatch(2);
        AtomicReference<Thread> deploymentThread = new AtomicReference<>();
        ExecutorService workers = delayedStartupWorkers(startSecondWorker, workersSubmitted);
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
        DelayedStartupTask delayedTask = new DelayedStartupTask();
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
                                        new TaskGroupContext(
                                                FLAKE_ID_GENERATOR.newId(),
                                                group,
                                                classLoaders,
                                                new ConcurrentHashMap<>()),
                                        null);
                            });
            deployment = submittedDeployment;
            assertTrue(workersSubmitted.await(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            // Both executor submissions have returned, so an unfinished deployment can only
            // be waiting for the delayed worker's startup signal, not submitting a worker.
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                Thread thread = deploymentThread.get();
                                return !submittedDeployment.isDone()
                                        && thread.getState() == Thread.State.WAITING;
                            });
            TaskGroupContext context = service.getActiveExecutionContext(location);
            if (expectedState == CANCELED) {
                service.cancelTaskGroup(location);
            } else {
                failFirstTask.countDown();
                assertTrue(firstTaskClosed.await(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            }
            // The group must reject callbacks even while the delayed worker cannot enter run().
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> service.asyncExecuteFunction(context, () -> {}));
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () ->
                            service.registerTimerFlushTask(
                                    new TaskLocation(location, delayedTask.getTaskID(), 0),
                                    () -> {},
                                    FLUSH_INTERVAL_MS));
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> delayedTask.cancellations.get() == 1);
            startSecondWorker.countDown();

            TaskExecutionState result =
                    deployment
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(expectedState, result.getExecutionState());
            if (expectedState == FAILED) {
                assertTrue(result.getThrowableMsg().contains(failureMessage));
            }
            // A late worker must neither initialize the canceled task nor repeat its cancel hook.
            Assertions.assertFalse(delayedTask.started.get());
            Assertions.assertNotNull(context.getClassLoaders());
            delayedTask.releaseCancellation.complete(null);
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> context.getClassLoaders() == null);
            assertEquals(1, delayedTask.cancellations.get());
        } finally {
            delayedTask.releaseCancellation.complete(null);
            failFirstTask.countDown();
            startSecondWorker.countDown();
            if (deployment != null) {
                deployment.cancel(true);
            }
            service.cancelTaskGroup(location);
            workers.shutdownNow();
            deployer.shutdownNow();
            workers.awaitTermination(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            deployer.awaitTermination(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            service.notifyCleanTaskGroupContext(location);
            ReflectionUtils.setField(service, "executorService", originalExecutor);
        }
    }

    /** Hold back the second worker while allowing the first worker and cancel hooks to run. */
    private static ExecutorService delayedStartupWorkers(
            CountDownLatch startSecondWorker, CountDownLatch workersSubmitted) {
        AtomicInteger workerNumber = new AtomicInteger();
        return new ThreadPoolExecutor(
                0,
                Integer.MAX_VALUE,
                1,
                TimeUnit.MINUTES,
                new SynchronousQueue<>(),
                command -> {
                    int number = workerNumber.incrementAndGet();
                    Thread thread =
                            new Thread(
                                    () -> runStartupWorker(command, number, startSecondWorker),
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
    }

    private static void runStartupWorker(
            Runnable command, int number, CountDownLatch startSecondWorker) {
        try {
            if (number == DELAYED_WORKER_NUMBER) {
                startSecondWorker.await();
            }
            command.run();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Keep the cancel hook alive across the terminal report to verify classloader ownership. */
    private static final class DelayedStartupTask extends TestTask {
        private final AtomicBoolean started = new AtomicBoolean();
        private final AtomicInteger cancellations = new AtomicInteger();
        private final CompletableFuture<Void> releaseCancellation = new CompletableFuture<>();

        private DelayedStartupTask() {
            super(new AtomicBoolean(true), 0, false);
        }

        @Override
        public void init() {
            started.set(true);
        }

        @Override
        public ProgressState call() {
            started.set(true);
            return ProgressState.DONE;
        }

        @Override
        public void cancel() {
            cancellations.incrementAndGet();
            releaseCancellation.orTimeout(CANCEL_HOOK_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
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

    /** Task cancellation must interrupt the current call without consuming the shared worker. */
    @Test
    public void testCooperativeWorkerSurvivesRepeatedCancellation() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        LinkedBlockingDeque<TaskTracker> queue = new LinkedBlockingDeque<>();
        LinkedBlockingQueue<Future<?>> handoff = new LinkedBlockingQueue<>();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        TaskExecutionService.RunBusWorkSupplier supplier =
                service.new RunBusWorkSupplier(executor, queue);
        TaskExecutionService.CooperativeTaskWorker worker =
                service.new CooperativeTaskWorker(queue, supplier, handoff);
        // Exercise the real start/stop bookkeeping without racing worker promotion on slow hosts.
        TaskCallTimer timer =
                new TaskCallTimer(
                        TimeUnit.SECONDS.toMillis(LIFECYCLE_TIMEOUT_SECONDS),
                        worker.keep,
                        supplier,
                        worker) {
                    @Override
                    public void start() {
                        // No timeout thread. All three deployments must use this worker.
                    }
                };
        ReflectionUtils.setField(worker, "timer", timer);
        ClassLoader workerLoader = Thread.currentThread().getContextClassLoader();
        ClassLoader taskLoader = new ClassLoader(workerLoader) {};
        List<CooperativeCallProbe> calls =
                Arrays.asList(
                        new CooperativeCallProbe(service, newTaskGroupLocation(), CANCELED),
                        new CooperativeCallProbe(service, newTaskGroupLocation(), CANCELED),
                        new CooperativeCallProbe(service, newTaskGroupLocation(), FINISHED));
        // Preload the queue. Taking an available task can succeed with the interrupt flag set.
        // An interrupted task can still yield MADE_PROGRESS instead of completing normally.
        for (CooperativeCallProbe task : calls) {
            task.group = installExecution(service, task.location, task);
            service.getActiveExecutionContext(task.location)
                    .getClassLoaders()
                    .put(task.getTaskID(), taskLoader);
            queue.add(new TaskTracker(task, task.group));
        }

        Future<?> workerFuture = executor.submit(worker);
        handoff.add(workerFuture);
        try {
            for (CooperativeCallProbe task : calls) {
                task.assertOutcome();
                Assertions.assertSame(taskLoader, task.loaderOnEntry);
            }
            assertEquals(1, calls.stream().map(task -> task.worker).distinct().count());
            Assertions.assertFalse(workerFuture.isDone());
            Thread idleWorker = calls.get(0).worker;
            // An idle worker and its watchdog must not keep the previous deployment reachable.
            Assertions.assertSame(workerLoader, idleWorker.getContextClassLoader());
            Field watchedTask = TaskCallTimer.class.getDeclaredField("taskTracker");
            watchedTask.setAccessible(true);
            Assertions.assertNull(watchedTask.get(timer));
        } finally {
            workerFuture.cancel(true);
            executor.shutdownNow();
            executor.awaitTermination(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            for (CooperativeCallProbe task : calls) {
                activeExecutions(service).remove(task.location);
                service.notifyCleanTaskGroupContext(task.location);
            }
        }
    }

    /**
     * Cancel from inside the call so the interrupt always arrives while this task owns the worker.
     */
    private static final class CooperativeCallProbe extends TestTask {
        private final TaskExecutionService service;
        private final TaskGroupLocation location;
        private final ExecutionState expected;
        private TaskGroupExecutionTracker group;
        private Thread worker;
        private ClassLoader loaderOnEntry;
        private boolean interruptedOnEntry;
        private boolean interruptedOnReturn;

        private CooperativeCallProbe(
                TaskExecutionService service, TaskGroupLocation location, ExecutionState expected) {
            super(new AtomicBoolean(true), 0, true);
            this.service = service;
            this.location = location;
            this.expected = expected;
        }

        @Override
        public ProgressState call() {
            worker = Thread.currentThread();
            loaderOnEntry = worker.getContextClassLoader();
            interruptedOnEntry = worker.isInterrupted();
            if (expected == FINISHED) {
                return ProgressState.DONE;
            }
            service.cancelTaskGroup(location);
            // Leave the flag set, just like a connector that restores its interrupt.
            interruptedOnReturn = worker.isInterrupted();
            return ProgressState.MADE_PROGRESS;
        }

        private void assertOutcome() throws Exception {
            TaskExecutionState result =
                    group.future.get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(expected, result.getExecutionState());
            Assertions.assertFalse(interruptedOnEntry);
            assertEquals(expected == CANCELED, interruptedOnReturn);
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

        Assertions.assertEquals(TaskDeployState.success(), taskDeployState);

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
        // Bind the thread backend to the spy so the test observes its actual failure report.
        ReflectionUtils.setField(
                taskExecutionService, "backend", new ThreadExecutionBackend(taskExecutionService));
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
     * Verifies that {@link TaskExecutionService#deployTask(Data)} is idempotent when the task group
     * at the same location is already running.
     *
     * <p>During master failover, the new master restores job state from the IMap and calls {@code
     * deployTask()} for every task group it finds in RUNNING or DEPLOYING state. Those task groups
     * may still be executing on the worker. Before this fix a second {@code deployTask()} call for
     * the same location threw {@code RuntimeException("TaskGroupLocation: ... already exists")},
     * causing the job to enter an infinite FAILED/restore loop. After this fix the call returns
     * {@link TaskDeployState#success()} without interrupting the running task, allowing the master
     * to reconnect normally.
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
        assertEquals(TaskDeployState.success(), firstResult);
        Assertions.assertNotNull(taskExecutionService.getActiveExecutionContext(location));

        // Second deploy while task is still active — simulates master-failover re-deploy.
        // Before this fix this threw RuntimeException("TaskGroupLocation: ... already exists").
        TaskDeployState secondResult = taskExecutionService.deployTask(data);
        assertEquals(TaskDeployState.success(), secondResult);

        // The original task group must still be active — not interrupted by the second deploy.
        Assertions.assertNotNull(taskExecutionService.getActiveExecutionContext(location));

        stop.set(true);
        taskExecutionService.cancelTaskGroup(location);
    }

    /** A late completion or failure can only stop work belonging to its own deployment. */
    @ParameterizedTest
    @EnumSource(
            value = ExecutionState.class,
            names = {"FINISHED", "FAILED"})
    public void testStaleTaskDoneCleansOnlyOwnedGenerationResources(ExecutionState expectedState)
            throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        TaskLocation taskLocation = new TaskLocation(location, 1L, 0);
        Task oldTask = taskAt(taskLocation);
        Task otherTask = taskAt(new TaskLocation(location, 2L, 0));
        TaskGroupExecutionTracker old = installExecution(service, location, oldTask, otherTask);
        TaskGroupContext oldContext = service.getActiveExecutionContext(location);
        ScheduledFuture<?> oldTimer =
                service.registerTimerFlushTask(
                        taskLocation, oldTask, () -> {}, PENDING_TIMER_INTERVAL_MS);

        Task replacement = taskAt(taskLocation);
        TaskGroupExecutionTracker current = installExecution(service, location, replacement);
        TaskGroupContext newContext = service.getActiveExecutionContext(location);
        ScheduledFuture<?> newTimer =
                service.registerTimerFlushTask(
                        taskLocation, replacement, () -> {}, PENDING_TIMER_INTERVAL_MS);
        try {
            if (expectedState == FAILED) {
                old.exception(new RuntimeException("stale generation task failed"));
            }
            old.taskDone(oldTask);
            assertEquals(expectedState == FAILED, oldTimer.isCancelled());
            Assertions.assertFalse(old.future.isDone());
            old.taskDone(otherTask);

            assertEquals(
                    expectedState,
                    old.future
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .getExecutionState());
            Assertions.assertTrue(oldTimer.isCancelled());
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> oldContext.getClassLoaders() == null);
            Assertions.assertSame(newContext, service.getActiveExecutionContext(location));
            ConcurrentMap<TaskGroupLocation, TaskGroupContext> finished =
                    getField(service, "finishedExecutionContexts");
            Assertions.assertFalse(finished.containsKey(location));
            Assertions.assertNotNull(newContext.getClassLoaders());
            Assertions.assertFalse(current.executionCompletedExceptionally());

            // A delayed registration or close for the same task ID must not replace or stop
            // the timer in the restored group.
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () ->
                            service.registerTimerFlushTask(
                                    taskLocation, oldTask, () -> {}, PENDING_TIMER_INTERVAL_MS));
            service.closeTimerFlushTask(taskLocation, oldTimer);
            Assertions.assertFalse(newTimer.isCancelled());
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> service.asyncExecuteFunction(oldContext, () -> {}));
            CountDownLatch called = new CountDownLatch(1);
            service.asyncExecuteFunction(newContext, called::countDown);
            assertTrue(called.await(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            service.cancelTaskGroup(location);
            Assertions.assertTrue(newTimer.isCancelled());
            current.taskDone(replacement);
            assertEquals(
                    CANCELED,
                    current.future
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .getExecutionState());
        } finally {
            oldTimer.cancel(false);
            newTimer.cancel(false);
            activeExecutions(service).remove(location);
            service.notifyCleanTaskGroupContext(location);
        }
    }

    /**
     * Stop the group either inside execute(), before submission returns, or after the executor
     * queued the command. In both cases the worker must check the original deployment at entry.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testQueuedCallbackCannotStartAfterCleanup(boolean finishDuringSubmission) {
        TaskExecutionService service = Mockito.spy(server.getTaskExecutionService());
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        ReflectionUtils.setField(service, TaskExecutionService.class, "executorService", executor);
        TaskGroupLocation location = newTaskGroupLocation();
        Task task = taskAt(new TaskLocation(location, 1L, 0));
        TaskGroupExecutionTracker tracker = installExecution(service, location, task);
        TaskGroupContext context = service.getActiveExecutionContext(location);
        AtomicReference<Runnable> queued = new AtomicReference<>();
        Mockito.doAnswer(
                        invocation -> {
                            queued.set(invocation.getArgument(0));
                            if (finishDuringSubmission) {
                                tracker.taskDone(task);
                            }
                            return null;
                        })
                .when(executor)
                .execute(Mockito.any(Runnable.class));
        try {
            AtomicBoolean called = new AtomicBoolean();
            service.asyncExecuteFunction(location, () -> called.set(true));
            if (!finishDuringSubmission) {
                tracker.taskDone(task);
            }
            Assertions.assertTrue(service.isTaskGroupEnded(location));
            Assertions.assertNull(context.getClassLoaders());
            service.notifyCleanTaskGroupContext(location);
            Task replacement = taskAt(new TaskLocation(location, 1L, 0));
            installExecution(service, location, replacement);
            queued.get().run();
            Assertions.assertFalse(called.get());
        } finally {
            activeExecutions(service).remove(location);
            service.notifyCleanTaskGroupContext(location);
        }
    }

    /** Restore replaces the recipient between lookup and submission of a checkpoint barrier. */
    @Test
    public void testBarrierSubmissionDoesNotRetryAgainstReplacement() throws Exception {
        TaskExecutionService service = Mockito.spy(server.getTaskExecutionService());
        TaskGroupLocation location = newTaskGroupLocation();
        TaskLocation target = new TaskLocation(location, 1L, 0);
        Task original = taskAt(target);
        Task replacement = taskAt(target);
        TaskGroupExecutionTracker tracker = installExecution(service, location, original);
        Mockito.doAnswer(
                        invocation -> {
                            Object resolved = invocation.callRealMethod();
                            tracker.taskDone(original);
                            service.notifyCleanTaskGroupContext(location);
                            installExecution(service, location, replacement);
                            return resolved;
                        })
                .doCallRealMethod()
                .when(service)
                .getActiveExecutionContext(location);

        Barrier barrier = Mockito.mock(Barrier.class);
        CheckpointBarrierTriggerOperation operation =
                new CheckpointBarrierTriggerOperation(barrier, target);
        operation.setService(workerWith(service));
        try {
            // The replacement is already available, so retrying the submission would succeed
            // and deliver a barrier intended for the previous deployment.
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class, operation::runInternal);
            Mockito.verify(service).getActiveExecutionContext(location);
            Mockito.verify(original, Mockito.never()).triggerBarrier(barrier);
            Mockito.verify(replacement, Mockito.never()).triggerBarrier(barrier);
        } finally {
            activeExecutions(service).remove(location);
            service.notifyCleanTaskGroupContext(location);
        }
    }

    /** A failed restore must leave the executor thread with its own original classloader. */
    @Test
    public void testRestoreFailureRestoresWorkerClassLoaderAndReportsError() throws Exception {
        TaskExecutionService service = Mockito.spy(server.getTaskExecutionService());
        TaskGroupLocation location = newTaskGroupLocation();
        TaskLocation target = new TaskLocation(location, 1L, 0);
        Task task = taskAt(target);
        TaskExecutionContext execution = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(task.getExecutionContext()).thenReturn(execution);
        AtomicReference<ClassLoader> duringRestore = new AtomicReference<>();
        Mockito.doAnswer(
                        invocation -> {
                            duringRestore.set(Thread.currentThread().getContextClassLoader());
                            throw new IllegalStateException("restore failed");
                        })
                .when(task)
                .restoreState(Mockito.anyList());

        // Use three distinct loaders so restoring the submitting thread's loader fails the test.
        ClassLoader taskLoader = new ClassLoader() {};
        ClassLoader workerLoader = new ClassLoader() {};
        ExecutorService worker = Executors.newSingleThreadExecutor();
        ReflectionUtils.setField(service, TaskExecutionService.class, "executorService", worker);
        try {
            installExecution(service, location, task);
            service.getActiveExecutionContext(location)
                    .getClassLoaders()
                    .put(target.getTaskID(), taskLoader);
            worker.submit(() -> Thread.currentThread().setContextClassLoader(workerLoader))
                    .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            NotifyTaskRestoreOperation operation =
                    new NotifyTaskRestoreOperation(target, Collections.emptyList());
            operation.setService(workerWith(service));
            operation.runInternal();

            // FIFO order guarantees the failure handler and loader restoration have both returned.
            ClassLoader afterRestore =
                    worker.submit(() -> Thread.currentThread().getContextClassLoader())
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertSame(taskLoader, duringRestore.get());
            Assertions.assertSame(workerLoader, afterRestore);
            Mockito.verify(execution)
                    .sendToMaster(Mockito.isA(CheckpointErrorReportOperation.class));
        } finally {
            activeExecutions(service).remove(location);
            worker.shutdownNow();
        }
    }

    /** A throwing callback and a timer both hold the loader until the last user leaves. */
    @Test
    public void testRunningCallbacksDeferReleaseWithoutDelayingCompletion() throws Exception {
        TaskExecutionService service = Mockito.spy(server.getTaskExecutionService());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ReflectionUtils.setField(service, TaskExecutionService.class, "executorService", executor);
        DefaultClassLoaderService loaders = new DefaultClassLoaderService(true, null);
        WorkerJobTable jobs = new WorkerJobTable(loaders);
        TaskGroupLocation location = newTaskGroupLocation();
        TaskLocation taskLocation = new TaskLocation(location, 1L, 0);
        Task task = taskAt(taskLocation);
        Task otherTask = taskAt(new TaskLocation(location, 2L, 0));
        WorkerJobTable.Deployment deployment = jobs.beginDeployment(location.getJobId());
        TaskGroupContext context =
                new TaskGroupContext(
                        FLAKE_ID_GENERATOR.newId(),
                        new TaskGroupDefaultImpl(
                                location, "callback", Arrays.asList(task, otherTask)),
                        new ConcurrentHashMap<>(),
                        new ConcurrentHashMap<>(),
                        deployment);
        TaskGroupExecutionTracker tracker =
                service.new TaskGroupExecutionTracker(context, new CompletableFuture<>());
        activeExecutions(service).put(location, tracker);
        // Both tasks acquired the same cached loader. Cleanup must return both references.
        Collection<URL> jars = Collections.emptyList();
        for (Task member : context.getTaskGroup().getTasks()) {
            ClassLoader loader = deployment.getOrResolveClassLoader(jars);
            context.getClassLoaders().put(member.getTaskID(), loader);
            context.getJars().put(member.getTaskID(), jars);
        }
        ClassLoader loader = context.getClassLoader(task.getTaskID());
        CountDownLatch entered = new CountDownLatch(2);
        CompletableFuture<Void> finishAsync = new CompletableFuture<>();
        CompletableFuture<Void> finishTimer = new CompletableFuture<>();
        try {
            service.asyncExecuteFunction(
                    context,
                    () -> {
                        entered.countDown();
                        finishAsync.join();
                        throw new IllegalStateException("callback failed");
                    });
            ScheduledFuture<?> timer =
                    service.registerTimerFlushTask(
                            taskLocation,
                            task,
                            () -> {
                                entered.countDown();
                                finishTimer.join();
                            },
                            FIRST_TICK_INTERVAL_MS);
            assertTrue(entered.await(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS));

            tracker.taskDone(otherTask);
            CompletableFuture.runAsync(() -> tracker.taskDone(task))
                    .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(
                    FINISHED,
                    tracker.future
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .getExecutionState());
            Assertions.assertTrue(timer.isCancelled());
            Assertions.assertSame(context, service.getExecutionContext(location));
            service.notifyCleanTaskGroupContext(location);
            assertEquals(2, loaders.queryClassLoaderReferenceCount(location.getJobId(), jars));

            finishAsync.complete(null);
            // A barrier on this single worker ensures even the exceptional callback has left.
            executor.submit(() -> {}).get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertSame(loader, context.getClassLoader(task.getTaskID()));
            assertEquals(2, loaders.queryClassLoaderReferenceCount(location.getJobId(), jars));
            finishTimer.complete(null);
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertNull(context.getClassLoaders());
                                assertEquals(
                                        0,
                                        loaders.queryClassLoaderReferenceCount(
                                                location.getJobId(), jars));
                            });
        } finally {
            finishAsync.complete(null);
            finishTimer.complete(null);
            service.closeTimerFlushTask(taskLocation);
            activeExecutions(service).remove(location);
            service.notifyCleanTaskGroupContext(location);
            executor.shutdownNow();
            loaders.close();
        }
    }

    /** A timer scheduled while its owner is finishing must never be left in the scheduler. */
    @Test
    public void testCleanupBeforeTimerRegistrationReturns() {
        TaskExecutionService service = Mockito.spy(server.getTaskExecutionService());
        ScheduledThreadPoolExecutor scheduler = Mockito.mock(ScheduledThreadPoolExecutor.class);
        ReflectionUtils.setField(
                service, TaskExecutionService.class, "timerFlushWorker", scheduler);
        TaskGroupLocation location = newTaskGroupLocation();
        TaskLocation taskLocation = new TaskLocation(location, 1L, 0);
        Task task = taskAt(taskLocation);
        TaskGroupExecutionTracker tracker = installExecution(service, location, task);
        ScheduledFuture<?> scheduled = Mockito.mock(ScheduledFuture.class);
        AtomicReference<Runnable> callback = new AtomicReference<>();
        Mockito.doAnswer(
                        invocation -> {
                            callback.set(invocation.getArgument(0));
                            tracker.taskDone(task);
                            return scheduled;
                        })
                .when(scheduler)
                .scheduleWithFixedDelay(
                        Mockito.any(Runnable.class),
                        Mockito.anyLong(),
                        Mockito.anyLong(),
                        Mockito.eq(TimeUnit.MILLISECONDS));
        try {
            AtomicBoolean called = new AtomicBoolean();
            ScheduledFuture<?> returned =
                    service.registerTimerFlushTask(
                            taskLocation, task, () -> called.set(true), FLUSH_INTERVAL_MS);
            Assertions.assertSame(scheduled, returned);
            Mockito.verify(scheduled).cancel(false);
            callback.get().run();
            Assertions.assertFalse(called.get());
        } finally {
            activeExecutions(service).remove(location);
            service.notifyCleanTaskGroupContext(location);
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

            installExecution(taskExecutionService, location, restoredCommitter);
            registration.get(REGISTRATION_WATCHDOG.toMillis(), TimeUnit.MILLISECONDS);

            Mockito.verify(restoredCommitter)
                    .receivedWriterRegister(writer, nodeEngine.getThisAddress());
        } finally {
            activeExecutions(taskExecutionService).remove(location);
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
        SinkRegisterOperation operation = new SinkRegisterOperation(writer, committer);
        operation.setService(workerWith(lookups));
        OperationAccessor.setCallerAddress(operation, nodeEngine.getThisAddress());
        return operation;
    }

    private static SeaTunnelServer workerWith(TaskExecutionService service) {
        SeaTunnelServer worker = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(worker.getTaskExecutionService()).thenReturn(service);
        return worker;
    }

    private TaskGroupLocation newTaskGroupLocation() {
        return new TaskGroupLocation(
                System.currentTimeMillis(), pipeLineId, FLAKE_ID_GENERATOR.newId());
    }

    private static TaskGroupContext newTaskGroupContext(long executionId, TaskGroup taskGroup) {
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        for (Task task : taskGroup.getTasks()) {
            classLoaders.put(task.getTaskID(), Thread.currentThread().getContextClassLoader());
        }
        // Synthetic tasks borrow the test loader without acquiring a reference from the service.
        return new TaskGroupContext(
                executionId, taskGroup, classLoaders, new ConcurrentHashMap<>());
    }

    private static Task taskAt(TaskLocation location) {
        Task task = Mockito.mock(Task.class);
        Mockito.when(task.getTaskID()).thenReturn(location.getTaskID());
        return task;
    }

    /**
     * Install a fully initialized tracker without starting workers so the test controls taskDone.
     */
    private static TaskGroupExecutionTracker installExecution(
            TaskExecutionService service, TaskGroupLocation location, Task... tasks) {
        TaskGroupContext context =
                newTaskGroupContext(
                        FLAKE_ID_GENERATOR.newId(),
                        new TaskGroupDefaultImpl(location, "test", Arrays.asList(tasks)));
        TaskGroupExecutionTracker tracker =
                service.new TaskGroupExecutionTracker(context, new CompletableFuture<>());
        activeExecutions(service).put(location, tracker);
        return tracker;
    }

    private static ConcurrentMap<TaskGroupLocation, TaskGroupExecutionTracker> activeExecutions(
            TaskExecutionService service) {
        return getField(service, "activeExecutions");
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
        installExecution(taskExecutionService, groupLocation, taskAt(taskLocation));

        try {
            ScheduledFuture<?> future =
                    taskExecutionService.registerTimerFlushTask(
                            taskLocation, () -> {}, FLUSH_INTERVAL_MS);
            Assertions.assertNotNull(future);
            Assertions.assertFalse(future.isCancelled());

            taskExecutionService.closeTimerFlushTask(taskLocation);
            Assertions.assertTrue(future.isCancelled());

            // Closing the last timer is idempotent and leaves the group open for more timers.
            taskExecutionService.closeTimerFlushTask(taskLocation);
            ScheduledFuture<?> next =
                    taskExecutionService.registerTimerFlushTask(
                            taskLocation, () -> {}, FLUSH_INTERVAL_MS);
            Assertions.assertFalse(next.isCancelled());
        } finally {
            taskExecutionService.closeTimerFlushTask(taskLocation);
            activeExecutions(taskExecutionService).remove(groupLocation);
        }
    }

    @Test
    public void testReRegisterTimerFlushCancelsPreviousFuture() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 202L);
        TaskLocation taskLocation = new TaskLocation(groupLocation, 1L, 1);
        installExecution(taskExecutionService, groupLocation, taskAt(taskLocation));

        try {
            ScheduledFuture<?> first =
                    taskExecutionService.registerTimerFlushTask(
                            taskLocation, () -> {}, FLUSH_INTERVAL_MS);
            ScheduledFuture<?> second =
                    taskExecutionService.registerTimerFlushTask(
                            taskLocation, () -> {}, PENDING_TIMER_INTERVAL_MS);

            Assertions.assertNotSame(first, second);
            Assertions.assertTrue(
                    first.isCancelled(), "previous future must be cancelled on re-register");
            Assertions.assertFalse(second.isCancelled(), "new future must remain active");

            taskExecutionService.closeTimerFlushTask(taskLocation, first);
            Assertions.assertFalse(second.isCancelled());
            taskExecutionService.closeTimerFlushTask(taskLocation, second);
            Assertions.assertTrue(second.isCancelled());
        } finally {
            taskExecutionService.closeTimerFlushTask(taskLocation);
            activeExecutions(taskExecutionService).remove(groupLocation);
        }
    }

    @Test
    public void testCloseTimerFlushOnUnknownLocationIsNoop() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation groupLocation = new TaskGroupLocation(jobId, pipeLineId, 203L);
        TaskLocation unknown = new TaskLocation(groupLocation, 1L, 99);

        Assertions.assertDoesNotThrow(() -> taskExecutionService.closeTimerFlushTask(unknown));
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

    /** A release between lookup and publication must also roll back the prepared classpaths. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void releaseDuringPreparationPreventsPublication(boolean failPreparation) throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        WorkerJobTable jobs = service.getJobTable();
        SlotService slots = server.getSlotService();
        long job = FLAKE_ID_GENERATOR.newId();
        TaskGroupLocation location = new TaskGroupLocation(job, 1, 1);
        SlotProfile profile = slots.requestSlot(job, new ResourceProfile()).getSlotProfile();
        SlotContext slot = slots.getSlotContext(profile);
        Task task = taskAt(new TaskLocation(location, 1L, 0));
        Mockito.doAnswer(
                        invocation -> {
                            slots.releaseSlot(job, profile);
                            assertTrue(jobs.containsJob(job));
                            if (failPreparation) {
                                throw new IllegalStateException("stale preparation failure");
                            }
                            return null;
                        })
                .when(task)
                .setTaskExecutionContext(Mockito.any());
        WorkerJobTable.Deployment deployment = slot.beginDeployment(job);
        TaskGroupContext context =
                new TaskGroupContext(
                        FLAKE_ID_GENERATOR.newId(),
                        new TaskGroupDefaultImpl(
                                location, "released", Collections.singletonList(task)),
                        new ConcurrentHashMap<>(),
                        new ConcurrentHashMap<>(),
                        deployment);
        context.getClassLoaders()
                .put(task.getTaskID(), deployment.getOrResolveClassLoader(emptySet()));
        try {
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> service.deployLocalTask(context, slot));
            Assertions.assertFalse(jobs.containsJob(job));
            Assertions.assertNull(context.getClassLoaders());
            Assertions.assertFalse(activeExecutions(service).containsKey(location));
            Mockito.verify(task, Mockito.never()).init();
        } finally {
            if (slot.getJobSlot().isOpen()) {
                slots.releaseSlot(job, profile);
            }
            deployment.close();
        }
    }

    /**
     * A blocked cancellation hook still owns a loader after the worker reports its terminal state.
     * That reference must never admit a new checkpoint notification to the sink.
     */
    @ParameterizedTest
    @EnumSource(
            value = ExecutionState.class,
            names = {"FAILED", "CANCELED"})
    void stoppedSinkRejectsCheckpointWhileCancellationStillOwnsLoader(ExecutionState terminal)
            throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        TaskLocation target = new TaskLocation(location, 1L, 0);
        Task sink = Mockito.mock(SinkAggregatedCommitterTask.class);
        Mockito.when(sink.getTaskID()).thenReturn(target.getTaskID());
        CountDownLatch cancelling = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Mockito.doAnswer(
                        invocation -> {
                            cancelling.countDown();
                            resume.await(CANCEL_HOOK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                            return null;
                        })
                .when(sink)
                .cancel();
        TaskGroupExecutionTracker tracker = installExecution(service, location, sink);
        TaskGroupContext context = tracker.getContext();
        CheckpointFinishedOperation complete = new CheckpointFinishedOperation(target, 7L, true);
        CheckpointFinishedOperation abort = new CheckpointFinishedOperation(target, 7L, false);
        CheckpointEndOperation end = new CheckpointEndOperation(target, 7L, true);
        complete.setService(server);
        abort.setService(server);
        end.setService(server);
        try {
            if (terminal == ExecutionState.CANCELED) {
                service.cancelTaskGroup(location, context.getExecutionId());
            } else {
                tracker.exception(new IOException("sink failed"));
            }
            assertTrue(cancelling.await(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            Assertions.assertThrows(TaskGroupContextNotFoundException.class, complete::runInternal);
            tracker.taskDone(sink);
            assertEquals(
                    terminal,
                    tracker.future
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                            .getExecutionState());
            assertTrue(service.isTaskGroupEnded(location));
            Assertions.assertNotNull(context.getClassLoader(target.getTaskID()));
            Assertions.assertThrows(TaskGroupContextNotFoundException.class, complete::runInternal);
            Assertions.assertThrows(TaskGroupContextNotFoundException.class, abort::runInternal);
            Assertions.assertThrows(TaskGroupContextNotFoundException.class, end::runInternal);
            Mockito.verify(sink, Mockito.never()).notifyCheckpointComplete(7L);
            Mockito.verify(sink, Mockito.never()).notifyCheckpointAborted(7L);
            Mockito.verify(sink, Mockito.never()).notifyCheckpointEnd(7L);
        } finally {
            resume.countDown();
            service.notifyCleanTaskGroupContext(location);
            activeExecutions(service).remove(location, tracker);
        }
        await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(() -> context.getClassLoaders() == null);
    }

    /** Cleanup during the final notification must not return a loader being used by the sink. */
    @Test
    void finalCheckpointRetainsOriginalLoaderUntilExceptionalExit() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        WorkerJobTable jobs = service.getJobTable();
        long job = FLAKE_ID_GENERATOR.newId();
        TaskGroupLocation location = new TaskGroupLocation(job, 1, 1);
        TaskLocation target = new TaskLocation(location, 1L, 0);
        long taskId = target.getTaskID();
        Task task = Mockito.mock(SinkAggregatedCommitterTask.class);
        Mockito.when(task.getTaskID()).thenReturn(taskId);
        WorkerJobTable.Deployment deployment = jobs.beginDeployment(job);
        ClassLoader loader = deployment.getOrResolveClassLoader(emptySet());
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        TaskGroupContext context =
                new TaskGroupContext(
                        FLAKE_ID_GENERATOR.newId(),
                        new TaskGroupDefaultImpl(
                                location, "checkpoint", Collections.singletonList(task)),
                        new ConcurrentHashMap<>(),
                        new ConcurrentHashMap<>(),
                        deployment);
        context.getClassLoaders().put(taskId, loader);
        TaskGroupExecutionTracker tracker =
                service.new TaskGroupExecutionTracker(context, new CompletableFuture<>());
        activeExecutions(service).put(location, tracker);
        try {
            tracker.taskDone(task);
            assertTrue(service.isTaskGroupEnded(location));
            assertTrue(jobs.containsJob(job));
            Mockito.doAnswer(
                            invocation -> {
                                service.notifyCleanTaskGroupContext(location);
                                Assertions.assertSame(
                                        loader, Thread.currentThread().getContextClassLoader());
                                Assertions.assertSame(loader, context.getClassLoader(taskId));
                                assertTrue(jobs.containsJob(job));
                                throw new IOException("checkpoint callback failed");
                            })
                    .when(task)
                    .notifyCheckpointComplete(42L);
            CheckpointFinishedOperation operation =
                    new CheckpointFinishedOperation(target, 42L, true);
            operation.setService(server);
            Assertions.assertThrows(IOException.class, operation::runInternal);
            Mockito.verify(task).notifyCheckpointComplete(42L);
            Assertions.assertSame(original, Thread.currentThread().getContextClassLoader());
            Assertions.assertFalse(jobs.containsJob(job));
            Assertions.assertNull(context.getClassLoaders());
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> context.runCheckpointCallback(taskId, ignored -> Assertions.fail()));
        } finally {
            service.notifyCleanTaskGroupContext(location);
        }
    }

    /** Replacement must retire a finished sink even when its cleanup notification was lost. */
    @Test
    void publishingReplacementRetiresPreviousCheckpointAccess() {
        TaskExecutionService service = unstartedService();
        TaskGroupLocation location = newTaskGroupLocation();
        try {
            Task sink = Mockito.mock(SinkAggregatedCommitterTask.class);
            Mockito.when(sink.getTaskID()).thenReturn(1L);
            TaskGroupExecutionTracker previous = installExecution(service, location, sink);
            TaskGroupContext finished = service.getActiveExecutionContext(location);
            previous.taskDone(sink);
            Assertions.assertNotNull(finished.getClassLoaders());

            Task replacement = taskAt(new TaskLocation(location, 2L, 0));
            Mockito.when(replacement.isThreadsShare()).thenReturn(true);
            TaskGroupContext current =
                    newTaskGroupContext(
                            FLAKE_ID_GENERATOR.newId(),
                            new TaskGroupDefaultImpl(
                                    location,
                                    "replacement",
                                    Collections.singletonList(replacement)));
            service.deployLocalTask(current, null);
            Assertions.assertSame(current, service.getActiveExecutionContext(location));
            Assertions.assertNull(finished.getClassLoaders());
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> finished.runCheckpointCallback(1L, ignored -> Assertions.fail()));
        } finally {
            service.shutdown();
        }
    }

    /** No shared consumer runs until the test explicitly starts the worker. */
    private TaskExecutionService unstartedService() {
        TaskExecutionService service =
                new TaskExecutionService(
                        server.getClassLoaderService(),
                        server.getTaskExecutionService().getNodeEngine(),
                        server.getEngineContext(),
                        server.getEventService());
        service.getSeaTunnelConfig()
                .getEngineConfig()
                .setTaskExecutionThreadShareMode(ThreadShareMode.PART);
        return service;
    }

    @Test
    void failedSharedInitClosesStartedTasksAndSkipsTheRest() throws Exception {
        TaskExecutionService service = unstartedService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task queued = taskAt(new TaskLocation(location, 1L, 0));
        Task failing = taskAt(new TaskLocation(location, 2L, 0));
        Task skipped = taskAt(new TaskLocation(location, 3L, 0));
        Task blocking = taskAt(new TaskLocation(location, 4L, 0));
        for (Task task : Arrays.asList(queued, failing, skipped)) {
            Mockito.when(task.isThreadsShare()).thenReturn(true);
        }
        NoClassDefFoundError cause = new NoClassDefFoundError("missing connector dependency");
        IOException closeFailure = new IOException("failed close");
        Mockito.doThrow(cause).when(failing).init();
        Mockito.doThrow(closeFailure).when(failing).close();
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location, "shared-init", Arrays.asList(queued, failing, skipped, blocking));
        TaskGroupContext context = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), group);
        try {
            TaskExecutionState result =
                    service.deployLocalTask(context, null)
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(FAILED, result.getExecutionState());
            assertTrue(result.getThrowableMsg().contains(cause.getMessage()));
            Assertions.assertArrayEquals(new Throwable[] {closeFailure}, cause.getSuppressed());
            Mockito.verify(queued).close();
            Mockito.verify(failing).close();
            Mockito.verify(skipped, Mockito.never()).init();
            Mockito.verify(blocking, Mockito.never()).init();
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> context.getClassLoaders() == null);
        } finally {
            service.shutdown();
        }
    }

    /** Future cancellation alone cannot retire a worker that has entered connector code. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void partialBlockingSubmissionRetiresOnlyUnstartedTasks(boolean entered) throws Exception {
        TaskExecutionService service = unstartedService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task queued = taskAt(new TaskLocation(location, 1L, 0));
        Mockito.when(queued.isThreadsShare()).thenReturn(true);
        Task first = taskAt(new TaskLocation(location, 2L, 0));
        Task rejected = taskAt(new TaskLocation(location, 3L, 0));
        Task skipped = taskAt(new TaskLocation(location, 4L, 0));
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location,
                        "partial-submission",
                        Arrays.asList(queued, first, rejected, skipped));
        TaskGroupContext context = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), group);
        CountDownLatch running = new CountDownLatch(1);
        CompletableFuture<Void> exit = new CompletableFuture<>();
        Mockito.when(first.call())
                .thenAnswer(
                        invocation -> {
                            running.countDown();
                            exit.join();
                            return ProgressState.DONE;
                        });
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        ExecutorService worker = Executors.newSingleThreadExecutor();
        ExecutorService deployer = Executors.newSingleThreadExecutor();
        AtomicReference<Runnable> accepted = new AtomicReference<>();
        AtomicInteger submissions = new AtomicInteger();
        Mockito.doAnswer(
                        invocation -> {
                            Runnable command = invocation.getArgument(0);
                            int index = submissions.incrementAndGet();
                            if (index == 1) {
                                accepted.set(command);
                                if (entered) {
                                    worker.execute(command);
                                    assertTrue(
                                            running.await(
                                                    LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                                }
                            } else if (index == 2) {
                                throw new RejectedExecutionException("second blocking worker");
                            } else {
                                // Worker creation can also fail while submitting cancellation.
                                if (!entered && index <= 2 + group.getTasks().size()) {
                                    throw new OutOfMemoryError("unable to create native thread");
                                }
                                worker.execute(command);
                            }
                            return null;
                        })
                .when(executor)
                .execute(Mockito.any(Runnable.class));
        ExecutorService original = getField(service, "executorService");
        ReflectionUtils.setField(service, "executorService", executor);
        try {
            PassiveCompletableFuture<TaskExecutionState> result =
                    deployer.submit(() -> service.deployLocalTask(context, null))
                            .get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (entered) {
                Assertions.assertFalse(result.isDone());
                Assertions.assertNotNull(context.getClassLoaders());
                exit.complete(null);
            } else {
                accepted.get().run();
                Mockito.verify(first, Mockito.never()).init();
            }
            TaskExecutionState state = result.get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(FAILED, state.getExecutionState());
            assertTrue(state.getThrowableMsg().contains("second blocking worker"));
            Mockito.verify(queued).close();
            Mockito.verify(rejected, Mockito.never()).init();
            Mockito.verify(skipped, Mockito.never()).init();
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> context.getClassLoaders() == null);
        } finally {
            exit.complete(null);
            deployer.shutdownNow();
            worker.shutdownNow();
            ReflectionUtils.setField(service, "executorService", original);
            service.shutdown();
        }
    }

    @Test
    void interruptedStartupDoesNotLeaveAPendingWorker() throws Exception {
        TaskExecutionService service = unstartedService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task task = taskAt(new TaskLocation(location, 1L, 0));
        TaskGroup group =
                new TaskGroupDefaultImpl(location, "interrupted", Collections.singletonList(task));
        TaskGroupContext context = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), group);
        ExecutorService original = getField(service, "executorService");
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        AtomicReference<Runnable> pending = new AtomicReference<>();
        Mockito.doAnswer(
                        invocation -> {
                            Runnable command = invocation.getArgument(0);
                            if (pending.compareAndSet(null, command)) {
                                Thread.currentThread().interrupt();
                            } else {
                                original.execute(command);
                            }
                            return null;
                        })
                .when(executor)
                .execute(Mockito.any(Runnable.class));
        ReflectionUtils.setField(service, "executorService", executor);
        try {
            PassiveCompletableFuture<TaskExecutionState> result =
                    service.deployLocalTask(context, null);
            assertTrue(Thread.interrupted());
            assertEquals(
                    FAILED,
                    result.get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getExecutionState());
            pending.get().run();
            Mockito.verify(task, Mockito.never()).init();
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> context.getClassLoaders() == null);
        } finally {
            Thread.interrupted();
            ReflectionUtils.setField(service, "executorService", original);
            service.shutdown();
        }
    }

    @Test
    void shutdownRetiresQueuedCooperativeTasks() throws Exception {
        TaskExecutionService service = unstartedService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task queued = taskAt(new TaskLocation(location, 1L, 0));
        Mockito.when(queued.isThreadsShare()).thenReturn(true);
        TaskGroup group =
                new TaskGroupDefaultImpl(location, "shutdown", Collections.singletonList(queued));
        TaskGroupContext context = newTaskGroupContext(FLAKE_ID_GENERATOR.newId(), group);
        try {
            PassiveCompletableFuture<TaskExecutionState> result =
                    service.deployLocalTask(context, null);
            Mockito.verify(queued).init();
            Assertions.assertFalse(result.isDone());
            service.shutdown();
            assertEquals(
                    CANCELED,
                    result.get(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getExecutionState());
            Mockito.verify(queued, Mockito.never()).call();
            Mockito.verify(queued).close();
            await().atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> context.getClassLoaders() == null);
        } finally {
            service.shutdown();
        }
    }
}
