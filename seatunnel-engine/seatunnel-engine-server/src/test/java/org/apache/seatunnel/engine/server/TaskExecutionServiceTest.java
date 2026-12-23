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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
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
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.NonNull;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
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

    @Test
    public void testStaleTaskDoneCleansOnlyOwnedGenerationResources() throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task oldTask = new TestTask(new AtomicBoolean(true), 0, true);
        TaskGroup oldTaskGroup =
                new TaskGroupDefaultImpl(location, "old-generation", Lists.newArrayList(oldTask));
        TaskGroup newTaskGroup =
                new TaskGroupDefaultImpl(
                        location,
                        "new-generation",
                        Lists.newArrayList(new TestTask(new AtomicBoolean(true), 0, true)));
        // The shared service can still be cleaning up deployments from another test.
        long oldExecutionId = FLAKE_ID_GENERATOR.newId();
        long newExecutionId = FLAKE_ID_GENERATOR.newId();
        TaskGroupContext oldContext = newTaskGroupContext(oldExecutionId, oldTaskGroup);
        TaskGroupContext newContext = newTaskGroupContext(newExecutionId, newTaskGroup);
        CompletableFuture<Void> oldCancellationFuture = new CompletableFuture<>();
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
        executionContexts.put(location, newContext);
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
            oldTracker.taskDone(oldTask);

            Assertions.assertSame(newContext, executionContexts.get(location));
            Assertions.assertFalse(finishedExecutionContexts.containsKey(location));
            assertEquals(oldExecutionId, oldContext.getExecutionId());
            assertEquals(newExecutionId, newContext.getExecutionId());
            Assertions.assertNull(oldContext.getClassLoaders());
            Assertions.assertNotNull(newContext.getClassLoaders());
            Assertions.assertTrue(oldAsyncFuture.isCancelled());
            Mockito.verify(oldTimerFlushFuture).cancel(false);
            Assertions.assertFalse(newCancellationFuture.isCancelled());
            Assertions.assertFalse(cancellationFutures.containsKey(oldContext));
            Assertions.assertSame(newCancellationFuture, cancellationFutures.get(newContext));
            Assertions.assertFalse(newAsyncFuture.isCancelled());
            Mockito.verify(newTimerFlushFuture, Mockito.never()).cancel(false);
            assertEquals(FINISHED, oldResultFuture.get().getExecutionState());
        } finally {
            executionContexts.remove(location);
            cancellationFutures.remove(newContext);
            asyncFutures.remove(newContext);
            timerFlushFutures.remove(newContext);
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
    public void testRedeployWithRetainedSlotReattachesAcrossExecutionIds() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        AtomicBoolean stop = new AtomicBoolean(false);
        long testJobId = FLAKE_ID_GENERATOR.newId();
        TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
        long firstExecutionId = FLAKE_ID_GENERATOR.newId();
        long secondExecutionId = FLAKE_ID_GENERATOR.newId();
        SlotProfile retainedSlot = newSlotProfile(testJobId, 10, "seq-retained");

        Data firstDeploy = newTestDeployData(testJobId, location, firstExecutionId, stop);
        Data secondDeploy = newTestDeployData(testJobId, location, secondExecutionId, stop);

        assertEquals(
                TaskDeployState.success(),
                taskExecutionService.deployTask(firstDeploy, retainedSlot));
        assertEquals(
                firstExecutionId,
                taskExecutionService.getActiveExecutionContext(location).getExecutionId());

        // Master failover generates a new executionId but reuses the same retained slot allocation.
        assertEquals(
                TaskDeployState.success(),
                taskExecutionService.deployTask(secondDeploy, retainedSlot));
        assertEquals(
                firstExecutionId,
                taskExecutionService.getActiveExecutionContext(location).getExecutionId(),
                "retained allocation must reattach without starting a second task");

        stop.set(true);
        taskExecutionService.cancelTaskGroup(location);
        await().atMost(5, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                taskExecutionService.getActiveExecutionContext(location);
                                return false;
                            } catch (TaskGroupContextNotFoundException e) {
                                return true;
                            }
                        });
    }

    @Test
    public void testRedeployWithNewSlotWhileOldContextActiveFailsThenSucceedsAfterCancel() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        AtomicBoolean firstStop = new AtomicBoolean(false);
        AtomicBoolean secondStop = new AtomicBoolean(false);
        long testJobId = FLAKE_ID_GENERATOR.newId();
        TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
        long firstExecutionId = FLAKE_ID_GENERATOR.newId();
        long secondExecutionId = FLAKE_ID_GENERATOR.newId();
        SlotProfile oldSlot = newSlotProfile(testJobId, 11, "seq-old");
        SlotProfile newSlot = newSlotProfile(testJobId, 12, "seq-new");

        Data firstDeploy = newTestDeployData(testJobId, location, firstExecutionId, firstStop);
        Data secondDeploy = newTestDeployData(testJobId, location, secondExecutionId, secondStop);

        assertEquals(
                TaskDeployState.success(), taskExecutionService.deployTask(firstDeploy, oldSlot));

        TaskDeployState conflictResult = taskExecutionService.deployTask(secondDeploy, newSlot);
        Assertions.assertFalse(
                conflictResult.isSuccess(),
                "deploying a new slot allocation while an older allocation is active must fail");
        assertEquals(
                firstExecutionId,
                taskExecutionService.getActiveExecutionContext(location).getExecutionId());

        // Cancelling the released old slot removes only the stale context; retry then succeeds.
        assertEquals(1, taskExecutionService.cancelTaskGroupsForSlot(testJobId, 11, "seq-old"));
        firstStop.set(true);
        await().atMost(5, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                taskExecutionService.getActiveExecutionContext(location);
                                return false;
                            } catch (TaskGroupContextNotFoundException e) {
                                return true;
                            }
                        });

        assertEquals(
                TaskDeployState.success(), taskExecutionService.deployTask(secondDeploy, newSlot));
        assertEquals(
                secondExecutionId,
                taskExecutionService.getActiveExecutionContext(location).getExecutionId());

        secondStop.set(true);
        taskExecutionService.cancelTaskGroup(location);
        await().atMost(5, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                taskExecutionService.getActiveExecutionContext(location);
                                return false;
                            } catch (TaskGroupContextNotFoundException e) {
                                return true;
                            }
                        });
    }

    @Test
    public void testDelayedSlotReleaseDoesNotCancelNewAllocationAtSameLocation() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        AtomicBoolean stop = new AtomicBoolean(false);
        long testJobId = FLAKE_ID_GENERATOR.newId();
        TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
        long newExecutionId = FLAKE_ID_GENERATOR.newId();
        SlotProfile newAllocationSameSlotId = newSlotProfile(testJobId, 13, "seq-2");

        assertEquals(
                TaskDeployState.success(),
                taskExecutionService.deployTask(
                        newTestDeployData(testJobId, location, newExecutionId, stop),
                        newAllocationSameSlotId));

        // A delayed release carrying the old sequence for the same slot ID must be a no-op.
        assertEquals(0, taskExecutionService.cancelTaskGroupsForSlot(testJobId, 13, "seq-1"));
        assertEquals(
                newExecutionId,
                taskExecutionService.getActiveExecutionContext(location).getExecutionId());

        ConcurrentMap<TaskGroupContext, CompletableFuture<Void>> cancellationFutures =
                getField(taskExecutionService, "cancellationFutures");
        TaskGroupContext activeContext = taskExecutionService.getActiveExecutionContext(location);
        Assertions.assertFalse(cancellationFutures.get(activeContext).isCancelled());

        stop.set(true);
        taskExecutionService.cancelTaskGroup(location);
        await().atMost(5, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                taskExecutionService.getActiveExecutionContext(location);
                                return false;
                            } catch (TaskGroupContextNotFoundException e) {
                                return true;
                            }
                        });
    }

    @Test
    public void testDefaultSlotServiceReleaseSlotCancelsOnlyMatchingAllocation() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        DefaultSlotService slotService = (DefaultSlotService) server.getSlotService();
        long testJobId = FLAKE_ID_GENERATOR.newId();
        TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
        AtomicBoolean firstStop = new AtomicBoolean(false);
        AtomicBoolean secondStop = new AtomicBoolean(false);

        SlotProfile firstSlot =
                slotService.requestSlot(testJobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(firstSlot);
        long firstExecutionId = FLAKE_ID_GENERATOR.newId();
        assertEquals(
                TaskDeployState.success(),
                taskExecutionService.deployTask(
                        newTestDeployData(testJobId, location, firstExecutionId, firstStop),
                        firstSlot));

        // Capture the active context and cancellation future before releasing so fast teardown
        // cannot race with the assertion.
        ConcurrentMap<TaskGroupContext, CompletableFuture<Void>> cancellationFutures =
                getField(taskExecutionService, "cancellationFutures");
        TaskGroupContext firstContext = taskExecutionService.getActiveExecutionContext(location);
        CompletableFuture<Void> firstCancelFuture = cancellationFutures.get(firstContext);
        // Releasing the slot cancels the task group bound to that exact allocation.
        slotService.releaseSlot(testJobId, firstSlot);
        assertTrue(firstCancelFuture.isCancelled());
        firstStop.set(true);
        await().atMost(5, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                taskExecutionService.getActiveExecutionContext(location);
                                return false;
                            } catch (TaskGroupContextNotFoundException e) {
                                return true;
                            }
                        });

        // A new assignment for the same job gets a fresh sequence; replaying the old release fails
        // and must not cancel the new deployment.
        SlotProfile secondSlot =
                slotService.requestSlot(testJobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(secondSlot);
        long secondExecutionId = FLAKE_ID_GENERATOR.newId();
        assertEquals(
                TaskDeployState.success(),
                taskExecutionService.deployTask(
                        newTestDeployData(testJobId, location, secondExecutionId, secondStop),
                        secondSlot));
        Assertions.assertThrows(
                WrongTargetSlotException.class,
                () -> slotService.releaseSlot(testJobId, firstSlot));
        TaskGroupContext secondContext = taskExecutionService.getActiveExecutionContext(location);
        CompletableFuture<Void> secondCancelFuture = cancellationFutures.get(secondContext);
        assertEquals(secondExecutionId, secondContext.getExecutionId());
        Assertions.assertFalse(secondCancelFuture.isCancelled());

        slotService.releaseSlot(testJobId, secondSlot);
        assertTrue(secondCancelFuture.isCancelled());
        secondStop.set(true);
        await().atMost(5, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                taskExecutionService.getActiveExecutionContext(location);
                                return false;
                            } catch (TaskGroupContextNotFoundException e) {
                                return true;
                            }
                        });
    }

    @Test
    public void testGetSlotContextValidatesOwnerSequenceAndReleasedState() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        DefaultSlotService slotService = newFixedSlotService(1, taskExecutionService);
        try {
            long firstJobId = FLAKE_ID_GENERATOR.newId();
            long secondJobId = FLAKE_ID_GENERATOR.newId();

            SlotProfile firstSlot =
                    slotService.requestSlot(firstJobId, new ResourceProfile()).getSlotProfile();
            Assertions.assertNotNull(firstSlot);
            SlotContext firstContext = slotService.getSlotContext(firstSlot);
            assertEquals(firstSlot.getSlotID(), firstContext.getSlotID());
            assertEquals(firstJobId, firstContext.getOwnerJobId());
            assertEquals(firstSlot.getSequence(), firstContext.getSlotSequence());

            // Null profile, wrong sequence, and wrong owner must all be rejected.
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slotService.getSlotContext(null));
            SlotProfile wrongSequence =
                    newSlotProfile(firstJobId, firstSlot.getSlotID(), "wrong-seq");
            Assertions.assertThrows(
                    WrongTargetSlotException.class,
                    () -> slotService.getSlotContext(wrongSequence));
            SlotProfile wrongOwner =
                    newSlotProfile(secondJobId, firstSlot.getSlotID(), firstSlot.getSequence());
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slotService.getSlotContext(wrongOwner));

            slotService.releaseSlot(firstJobId, firstSlot);
            assertTrue(firstContext.isReleased());
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slotService.getSlotContext(firstSlot));

            // Reassign the same fixed slot ID to another job; the stale profile must stay rejected
            // and keep its original sequence snapshot.
            String firstSequence = firstSlot.getSequence();
            SlotProfile secondSlot =
                    slotService.requestSlot(secondJobId, new ResourceProfile()).getSlotProfile();
            Assertions.assertNotNull(secondSlot);
            assertEquals(firstSlot.getSlotID(), secondSlot.getSlotID());
            assertEquals(firstSequence, firstSlot.getSequence());
            Assertions.assertNotEquals(firstSequence, secondSlot.getSequence());
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slotService.getSlotContext(firstSlot));
            SlotContext secondContext = slotService.getSlotContext(secondSlot);
            assertEquals(secondJobId, secondContext.getOwnerJobId());
            assertEquals(secondSlot.getSequence(), secondContext.getSlotSequence());
            Assertions.assertFalse(secondContext.isReleased());
            slotService.releaseSlot(secondJobId, secondSlot);
        } finally {
            slotService.close();
        }
    }

    @Test
    public void testDeployTaskOperationRefusesPublishWhenSlotReleasedBeforePublication()
            throws Exception {
        TaskExecutionService spiedService = Mockito.spy(server.getTaskExecutionService());
        Mockito.doNothing()
                .when(spiedService)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
        DefaultSlotService slotService = newFixedSlotService(1, spiedService);
        SeaTunnelServer testServer = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(testServer.getSlotService()).thenReturn(slotService);
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();

        File testJar = File.createTempFile("release-before-publish", ".jar");
        testJar.deleteOnExit();
        Set<URL> testJars = Collections.singleton(testJar.toURI().toURL());

        CountDownLatch reachedBeforePublish = new CountDownLatch(1);
        CountDownLatch resumePublish = new CountDownLatch(1);
        AtomicBoolean pausedOnce = new AtomicBoolean(false);
        Mockito.doAnswer(
                        invocation -> {
                            if (pausedOnce.compareAndSet(false, true)) {
                                reachedBeforePublish.countDown();
                                assertTrue(resumePublish.await(5, TimeUnit.SECONDS));
                            }
                            return invocation.callRealMethod();
                        })
                .when(spiedService)
                .deployLocalTask(
                        Mockito.anyLong(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            long testJobId = FLAKE_ID_GENERATOR.newId();
            TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
            long executionId = FLAKE_ID_GENERATOR.newId();
            AtomicBoolean stop = new AtomicBoolean(false);
            SlotProfile slotA =
                    slotService.requestSlot(testJobId, new ResourceProfile()).getSlotProfile();
            Assertions.assertNotNull(slotA);
            Data deployData = newTestDeployData(testJobId, location, executionId, stop, testJars);

            DeployTaskOperation deployOp = new DeployTaskOperation(slotA, deployData);
            deployOp.setService(testServer);

            Future<TaskDeployState> deployFuture =
                    executor.submit(
                            () -> {
                                deployOp.runInternal();
                                return (TaskDeployState) deployOp.getResponse();
                            });

            assertTrue(
                    reachedBeforePublish.await(5, TimeUnit.SECONDS),
                    "deployment must reach publication boundary after slot lookup");

            // Release the owning allocation while deployment holds its resolved SlotContext.
            slotService.releaseSlot(testJobId, slotA);
            resumePublish.countDown();

            TaskDeployState result = deployFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertFalse(
                    result.isSuccess(), "stale deployment after release must not report success");
            assertTrue(result.getThrowableMsg().contains("WrongTargetSlotException"));
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> spiedService.getActiveExecutionContext(location));
            Assertions.assertEquals(
                    0, classLoaderService.queryClassLoaderReferenceCount(testJobId, testJars));
            Mockito.verify(spiedService, Mockito.never())
                    .notifyTaskStatusToMaster(Mockito.eq(location), Mockito.any());
        } finally {
            resumePublish.countDown();
            executor.shutdownNow();
            slotService.close();
            testJar.delete();
        }
    }

    @Test
    public void testDelayedDeployTaskOperationRejectedAfterSlotIdReassignment() throws Exception {
        TaskExecutionService spiedService = Mockito.spy(server.getTaskExecutionService());
        Mockito.doNothing()
                .when(spiedService)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
        DefaultSlotService slotService = newFixedSlotService(1, spiedService);
        SeaTunnelServer testServer = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(testServer.getSlotService()).thenReturn(slotService);
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();

        File jobAJar = File.createTempFile("delayed-job-a", ".jar");
        jobAJar.deleteOnExit();
        Set<URL> jobAJars = Collections.singleton(jobAJar.toURI().toURL());

        long jobA = FLAKE_ID_GENERATOR.newId();
        long jobB = FLAKE_ID_GENERATOR.newId();
        TaskGroupLocation locationA = new TaskGroupLocation(jobA, 1, 1);
        TaskGroupLocation locationB = new TaskGroupLocation(jobB, 1, 1);
        long executionA = FLAKE_ID_GENERATOR.newId();
        long executionB = FLAKE_ID_GENERATOR.newId();
        AtomicBoolean stopA = new AtomicBoolean(false);
        AtomicBoolean stopB = new AtomicBoolean(false);

        CountDownLatch jobAReachedAfterLookup = new CountDownLatch(1);
        CountDownLatch resumeJobA = new CountDownLatch(1);
        Mockito.doAnswer(
                        invocation -> {
                            TaskGroupImmutableInformation info = invocation.getArgument(0);
                            if (info.getExecutionId() == executionA) {
                                jobAReachedAfterLookup.countDown();
                                assertTrue(resumeJobA.await(5, TimeUnit.SECONDS));
                            }
                            return invocation.callRealMethod();
                        })
                .when(spiedService)
                .deployTask(
                        Mockito.any(TaskGroupImmutableInformation.class),
                        Mockito.any(),
                        Mockito.any());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            SlotProfile slotA =
                    slotService.requestSlot(jobA, new ResourceProfile()).getSlotProfile();
            Assertions.assertNotNull(slotA);
            DeployTaskOperation opA =
                    new DeployTaskOperation(
                            slotA,
                            newTestDeployData(jobA, locationA, executionA, stopA, jobAJars));
            opA.setService(testServer);

            Future<TaskDeployState> futureA =
                    executor.submit(
                            () -> {
                                opA.runInternal();
                                return (TaskDeployState) opA.getResponse();
                            });

            assertTrue(jobAReachedAfterLookup.await(5, TimeUnit.SECONDS));

            // Release allocation A and reassign the exact same fixed slot ID to job B.
            slotService.releaseSlot(jobA, slotA);
            SlotProfile slotB =
                    slotService.requestSlot(jobB, new ResourceProfile()).getSlotProfile();
            Assertions.assertNotNull(slotB);
            assertEquals(slotA.getSlotID(), slotB.getSlotID());
            Assertions.assertNotEquals(slotA.getSequence(), slotB.getSequence());

            DeployTaskOperation opB =
                    new DeployTaskOperation(
                            slotB, newTestDeployData(jobB, locationB, executionB, stopB));
            opB.setService(testServer);
            opB.runInternal();
            assertEquals(TaskDeployState.success(), opB.getResponse());

            ConcurrentMap<TaskGroupContext, CompletableFuture<Void>> cancellationFutures =
                    getField(spiedService, "cancellationFutures");
            TaskGroupContext contextB = spiedService.getActiveExecutionContext(locationB);
            CompletableFuture<Void> cancelFutureB = cancellationFutures.get(contextB);

            // Resume delayed deployment A; it must fail without disturbing allocation B.
            resumeJobA.countDown();
            TaskDeployState resultA = futureA.get(5, TimeUnit.SECONDS);
            Assertions.assertFalse(resultA.isSuccess());
            assertTrue(resultA.getThrowableMsg().contains("WrongTargetSlotException"));
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> spiedService.getActiveExecutionContext(locationA));
            Assertions.assertEquals(
                    0, classLoaderService.queryClassLoaderReferenceCount(jobA, jobAJars));
            assertEquals(
                    executionB, spiedService.getActiveExecutionContext(locationB).getExecutionId());
            Assertions.assertFalse(cancelFutureB.isCancelled());
            assertEquals(slotB.getSequence(), slotService.getSlotContext(slotB).getSlotSequence());
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slotService.getSlotContext(slotA));

            // Releasing slot B cancels allocation B cleanly.
            slotService.releaseSlot(jobB, slotB);
            assertTrue(cancelFutureB.isCancelled());
            stopB.set(true);
            await().atMost(5, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                try {
                                    spiedService.getActiveExecutionContext(locationB);
                                    return false;
                                } catch (TaskGroupContextNotFoundException e) {
                                    return true;
                                }
                            });
        } finally {
            resumeJobA.countDown();
            executor.shutdownNow();
            slotService.close();
            jobAJar.delete();
        }
    }

    @Test
    public void testSlotPublicationBeforeReleaseIsCancelledAndRepeatedReleaseIsRejected()
            throws Exception {
        TaskExecutionService realService = server.getTaskExecutionService();
        TaskExecutionService spiedService = Mockito.spy(realService);
        Mockito.doNothing()
                .when(spiedService)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());
        DefaultSlotService slotService = newFixedSlotService(1, spiedService);
        SeaTunnelServer testServer = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(testServer.getSlotService()).thenReturn(slotService);
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();

        File testJar = File.createTempFile("publish-before-release", ".jar");
        testJar.deleteOnExit();
        Set<URL> testJars = Collections.singleton(testJar.toURI().toURL());

        CountDownLatch contextPublished = new CountDownLatch(1);
        CountDownLatch resumeAfterPublish = new CountDownLatch(1);
        Mockito.doAnswer(
                        invocation -> {
                            Runnable originalCallback = invocation.getArgument(4);
                            Runnable gatedCallback =
                                    () -> {
                                        originalCallback.run();
                                        contextPublished.countDown();
                                        try {
                                            assertTrue(
                                                    resumeAfterPublish.await(5, TimeUnit.SECONDS));
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                            throw new RuntimeException(e);
                                        }
                                    };
                            return realService.deployLocalTask(
                                    invocation.getArgument(0),
                                    invocation.getArgument(1),
                                    invocation.getArgument(2),
                                    invocation.getArgument(3),
                                    gatedCallback,
                                    invocation.getArgument(5),
                                    invocation.getArgument(6),
                                    invocation.getArgument(7));
                        })
                .when(spiedService)
                .deployLocalTask(
                        Mockito.anyLong(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any(),
                        Mockito.any());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            long testJobId = FLAKE_ID_GENERATOR.newId();
            TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
            long executionId = FLAKE_ID_GENERATOR.newId();
            AtomicBoolean stop = new AtomicBoolean(false);
            SlotProfile slot =
                    slotService.requestSlot(testJobId, new ResourceProfile()).getSlotProfile();
            Assertions.assertNotNull(slot);
            DeployTaskOperation deployOp =
                    new DeployTaskOperation(
                            slot,
                            newTestDeployData(testJobId, location, executionId, stop, testJars));
            deployOp.setService(testServer);

            Future<TaskDeployState> deployFuture =
                    executor.submit(
                            () -> {
                                deployOp.runInternal();
                                return (TaskDeployState) deployOp.getResponse();
                            });

            assertTrue(contextPublished.await(5, TimeUnit.SECONDS));
            ConcurrentMap<TaskGroupContext, CompletableFuture<Void>> cancellationFutures =
                    getField(spiedService, "cancellationFutures");
            TaskGroupContext publishedContext = spiedService.getActiveExecutionContext(location);
            CompletableFuture<Void> cancelFuture = cancellationFutures.get(publishedContext);

            // Release wins right after publication and before tasks are submitted.
            slotService.releaseSlot(testJobId, slot);
            assertTrue(cancelFuture.isCancelled());

            // Repeating the same release fails and does not duplicate release accounting.
            Assertions.assertThrows(
                    WrongTargetSlotException.class,
                    () -> slotService.releaseSlot(testJobId, slot));

            resumeAfterPublish.countDown();
            deployFuture.get(5, TimeUnit.SECONDS);
            stop.set(true);

            await().atMost(5, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                try {
                                    spiedService.getActiveExecutionContext(location);
                                    return false;
                                } catch (TaskGroupContextNotFoundException e) {
                                    return true;
                                }
                            });
            Assertions.assertEquals(
                    0, classLoaderService.queryClassLoaderReferenceCount(testJobId, testJars));
        } finally {
            resumeAfterPublish.countDown();
            executor.shutdownNow();
            slotService.close();
            testJar.delete();
        }
    }

    @Test
    public void testConcurrentDeploymentsAtSameLocationAllowOnlyOneActiveContext()
            throws Exception {
        TaskExecutionService spiedService = Mockito.spy(server.getTaskExecutionService());
        DefaultSlotService slotService = newFixedSlotService(2, spiedService);
        SeaTunnelServer testServer = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(testServer.getSlotService()).thenReturn(slotService);

        CyclicBarrier barrier = new CyclicBarrier(2);
        Mockito.doAnswer(
                        invocation -> {
                            barrier.await(5, TimeUnit.SECONDS);
                            return invocation.callRealMethod();
                        })
                .when(spiedService)
                .deployTask(
                        Mockito.any(TaskGroupImmutableInformation.class),
                        Mockito.any(),
                        Mockito.any());

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            long testJobId = FLAKE_ID_GENERATOR.newId();
            TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
            AtomicBoolean stop = new AtomicBoolean(false);
            SlotProfile slotA =
                    slotService.requestSlot(testJobId, new ResourceProfile()).getSlotProfile();
            SlotProfile slotB =
                    slotService.requestSlot(testJobId, new ResourceProfile()).getSlotProfile();
            Assertions.assertNotNull(slotA);
            Assertions.assertNotNull(slotB);

            DeployTaskOperation opA =
                    new DeployTaskOperation(
                            slotA,
                            newTestDeployData(
                                    testJobId, location, FLAKE_ID_GENERATOR.newId(), stop));
            DeployTaskOperation opB =
                    new DeployTaskOperation(
                            slotB,
                            newTestDeployData(
                                    testJobId, location, FLAKE_ID_GENERATOR.newId(), stop));
            opA.setService(testServer);
            opB.setService(testServer);

            Future<TaskDeployState> futureA =
                    executor.submit(
                            () -> {
                                opA.runInternal();
                                return (TaskDeployState) opA.getResponse();
                            });
            Future<TaskDeployState> futureB =
                    executor.submit(
                            () -> {
                                opB.runInternal();
                                return (TaskDeployState) opB.getResponse();
                            });

            TaskDeployState stateA = futureA.get(5, TimeUnit.SECONDS);
            TaskDeployState stateB = futureB.get(5, TimeUnit.SECONDS);
            int successCount = (stateA.isSuccess() ? 1 : 0) + (stateB.isSuccess() ? 1 : 0);
            int failureCount = (!stateA.isSuccess() ? 1 : 0) + (!stateB.isSuccess() ? 1 : 0);
            assertEquals(1, successCount, "exactly one allocation must publish");
            assertEquals(1, failureCount, "the conflicting allocation must fail");

            SlotProfile winner = stateA.isSuccess() ? slotA : slotB;
            SlotProfile loser = stateA.isSuccess() ? slotB : slotA;
            slotService.releaseSlot(testJobId, loser);
            // Releasing the losing slot must not cancel the winning context.
            TaskGroupContext active = spiedService.getActiveExecutionContext(location);
            assertEquals(winner.getSlotID(), active.getSlotId());
            assertEquals(winner.getSequence(), active.getSlotSequence());

            slotService.releaseSlot(testJobId, winner);
            stop.set(true);
            await().atMost(5, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                try {
                                    spiedService.getActiveExecutionContext(location);
                                    return false;
                                } catch (TaskGroupContextNotFoundException e) {
                                    return true;
                                }
                            });
        } finally {
            executor.shutdownNow();
            slotService.close();
        }
    }

    @Test
    public void testReattachRejectedWhenSlotContextAlreadyReleased() {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        DefaultSlotService slotService = newFixedSlotService(1, taskExecutionService);
        try {
            long testJobId = FLAKE_ID_GENERATOR.newId();
            TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
            AtomicBoolean stop = new AtomicBoolean(false);
            SlotProfile slot =
                    slotService.requestSlot(testJobId, new ResourceProfile()).getSlotProfile();
            SlotContext context = slotService.getSlotContext(slot);
            Data firstDeploy =
                    newTestDeployData(testJobId, location, FLAKE_ID_GENERATOR.newId(), stop);
            Data secondDeploy =
                    newTestDeployData(testJobId, location, FLAKE_ID_GENERATOR.newId(), stop);

            assertEquals(
                    TaskDeployState.success(),
                    taskExecutionService.deployTask(firstDeploy, slot, context));
            // Active context with valid allocation still reattaches idempotently.
            assertEquals(
                    TaskDeployState.success(),
                    taskExecutionService.deployTask(secondDeploy, slot, context));

            // Once released, reattach with the stale SlotContext must fail loudly.
            slotService.releaseSlot(testJobId, slot);
            TaskDeployState staleReattach =
                    taskExecutionService.deployTask(secondDeploy, slot, context);
            Assertions.assertFalse(staleReattach.isSuccess());
            assertTrue(staleReattach.getThrowableMsg().contains("WrongTargetSlotException"));

            stop.set(true);
            await().atMost(5, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                try {
                                    taskExecutionService.getActiveExecutionContext(location);
                                    return false;
                                } catch (TaskGroupContextNotFoundException e) {
                                    return true;
                                }
                            });
        } finally {
            slotService.close();
        }
    }

    private DefaultSlotService newFixedSlotService(
            int slotNum, TaskExecutionService taskExecutionService) {
        SlotServiceConfig config = new SlotServiceConfig();
        config.setDynamicSlot(false);
        config.setSlotNum(slotNum);
        DefaultSlotService slotService =
                new DefaultSlotService((NodeEngineImpl) nodeEngine, taskExecutionService, config);
        slotService.init();
        return slotService;
    }

    private SlotProfile newSlotProfile(long ownerJobId, int slotId, String sequence) {
        SlotProfile profile =
                new SlotProfile(
                        nodeEngine.getThisAddress(), slotId, new ResourceProfile(), sequence);
        profile.assign(ownerJobId, sequence);
        return profile;
    }

    private Data newTestDeployData(
            long testJobId, TaskGroupLocation location, long executionId, AtomicBoolean stop) {
        return newTestDeployData(testJobId, location, executionId, stop, emptySet());
    }

    private Data newTestDeployData(
            long testJobId,
            TaskGroupLocation location,
            long executionId,
            AtomicBoolean stop,
            Set<URL> jars) {
        TestTask testTask1 = new TestTask(stop, 500, true);
        TestTask testTask2 = new TestTask(stop, 500, false);
        TaskGroupImmutableInformation info =
                new TaskGroupImmutableInformation(
                        testJobId,
                        executionId,
                        TaskGroupType.INTERMEDIATE_BLOCKING_QUEUE,
                        location,
                        "slot-allocation-test",
                        Arrays.asList(
                                nodeEngine.getSerializationService().toData(testTask1),
                                nodeEngine.getSerializationService().toData(testTask2)),
                        Arrays.asList(jars, jars),
                        Arrays.asList(emptySet(), emptySet()));
        return nodeEngine.getSerializationService().toData(info);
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
