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
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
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
import org.apache.seatunnel.engine.server.execution.TaskTracker;
import org.apache.seatunnel.engine.server.execution.TestTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import lombok.NonNull;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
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
     * Verifies the {@code onContextPublished} half of the post-publication boundary in
     * apache/seatunnel#12164 (paired with {@link
     * #testDeployLocalTaskRollsBackAfterPartialBlockingSubmitRejection} which covers task
     * submission): a failure after context publication rolls back {@code executionContexts} and
     * {@code cancellationFutures}, so a later {@link TaskExecutionService#deployTask(Data)} for the
     * same {@link TaskGroupLocation} actually redeploys instead of hitting the master-failover skip
     * branch forever.
     */
    @Test
    public void testDeployLocalTaskRollsBackAfterPostPublishFailureAndAllowsRedeploy()
            throws Exception {
        TaskExecutionService taskExecutionService = Mockito.spy(server.getTaskExecutionService());
        Mockito.doNothing()
                .when(taskExecutionService)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        long testJobId = System.currentTimeMillis();
        TaskGroupLocation location = new TaskGroupLocation(testJobId, 1, 1);
        TestTask firstAttemptTask = new TestTask(new AtomicBoolean(false), 300, true);
        TaskGroupDefaultImpl firstAttemptGroup =
                new TaskGroupDefaultImpl(
                        location, "post-publish-failure", Lists.newArrayList(firstAttemptTask));

        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(
                firstAttemptTask.getTaskID(), Thread.currentThread().getContextClassLoader());
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();

        RejectedExecutionException publishFailure =
                new RejectedExecutionException("simulated executor rejection after publish");
        try {
            PassiveCompletableFuture<TaskExecutionState> failedFuture =
                    taskExecutionService.deployLocalTask(
                            FLAKE_ID_GENERATOR.newId(),
                            firstAttemptGroup,
                            classLoaders,
                            jars,
                            () -> {
                                throw publishFailure;
                            },
                            failure -> {});

            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(failedFuture.isDone()));
            TaskExecutionState failedState = failedFuture.join();
            assertEquals(FAILED, failedState.getExecutionState());
            assertTrue(failedState.getThrowableMsg().contains(publishFailure.getMessage()));
            assertFailedGenerationAccounting(taskExecutionService, location, 1);
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> taskExecutionService.getActiveExecutionContext(location));
            Assertions.assertFalse(
                    hasCancellationFutureForLocation(taskExecutionService, location),
                    "cancellation future must not leak after post-publish failure");
            ConcurrentMap<TaskGroupLocation, TaskGroupContext> finishedExecutionContexts =
                    getField(taskExecutionService, "finishedExecutionContexts");
            Assertions.assertTrue(
                    finishedExecutionContexts.containsKey(location),
                    "rolled-back deployment must be recorded in finishedExecutionContexts");

            ExecutionMarkerTask.reset();
            Task redeployTask = new ExecutionMarkerTask();

            TaskGroupImmutableInformation redeployInfo =
                    new TaskGroupImmutableInformation(
                            testJobId,
                            FLAKE_ID_GENERATOR.newId(),
                            TaskGroupType.DEFAULT,
                            location,
                            "post-publish-failure-redeploy",
                            Collections.singletonList(
                                    nodeEngine.getSerializationService().toData(redeployTask)),
                            Collections.singletonList(emptySet()),
                            Collections.singletonList(emptySet()));
            Data redeployData = nodeEngine.getSerializationService().toData(redeployInfo);

            TaskDeployState redeployState = taskExecutionService.deployTask(redeployData);
            assertEquals(TaskDeployState.success(), redeployState);
            Assertions.assertNotNull(taskExecutionService.getActiveExecutionContext(location));

            await().atMost(10, TimeUnit.SECONDS).until(ExecutionMarkerTask::wasExecuted);
            Assertions.assertTrue(
                    ExecutionMarkerTask.wasExecuted(),
                    "second deployTask must actually execute after post-publish rollback");
        } finally {
            ExecutionMarkerTask.requestStop();
            taskExecutionService.cancelTaskGroup(location);
        }
    }

    /**
     * Regression for the task-submission half of the post-publication boundary in
     * apache/seatunnel#12164 (paired with {@link
     * #testDeployLocalTaskRollsBackAfterPostPublishFailureAndAllowsRedeploy} which covers {@code
     * onContextPublished}): {@code submitBlockingTask} throws {@link RejectedExecutionException}
     * after at least one blocking worker was already accepted and after a thread-share task was
     * already enqueued.
     *
     * <p>Asserts the failed attempt is fully rolled back (no active context, no cancellation
     * future, no residual cooperative-queue work, no leaked classloader reference) and a later
     * {@link TaskExecutionService#deployTask(Data)} for the same {@link TaskGroupLocation} actually
     * executes rather than only returning success via the master-failover skip branch.
     */
    @Test
    public void testDeployLocalTaskRollsBackAfterPartialBlockingSubmitRejection() throws Exception {
        TaskExecutionService realService = server.getTaskExecutionService();
        TaskExecutionService taskExecutionService = Mockito.spy(realService);
        Mockito.doNothing()
                .when(taskExecutionService)
                .notifyTaskStatusToMaster(Mockito.any(), Mockito.any());

        ThreadShareMode previousMode =
                realService
                        .getSeaTunnelConfig()
                        .getEngineConfig()
                        .getTaskExecutionThreadShareMode();
        CountDownLatch firstBlockingEnteredCall = new CountDownLatch(1);
        CountDownLatch firstBlockingInterruptedExit = new CountDownLatch(1);
        AtomicBoolean firstBlockingCallGateSatisfied = new AtomicBoolean(false);
        AtomicBoolean firstBlockingCallGateTimedOut = new AtomicBoolean(false);
        AtomicInteger acceptedBlockingSubmits = new AtomicInteger();
        ExecutorService rejectingExecutor = null;
        File testJar = null;
        TaskGroupLocation location = null;
        try {
            realService
                    .getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.PART);
            rejectingExecutor =
                    new ThreadPoolExecutor(
                            2, 2, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
                        @Override
                        public Future<?> submit(Runnable task) {
                            if (acceptedBlockingSubmits.getAndIncrement() >= 1) {
                                try {
                                    if (firstBlockingEnteredCall.await(10, TimeUnit.SECONDS)) {
                                        firstBlockingCallGateSatisfied.set(true);
                                    } else {
                                        firstBlockingCallGateTimedOut.set(true);
                                    }
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new RejectedExecutionException(e);
                                }
                                throw new RejectedExecutionException(
                                        "reject after partial blocking submit");
                            }
                            return super.submit(task);
                        }
                    };
            // Mockito.spy() may not share instance fields with the real object; set the override on
            // both so submitBlockingTask always sees the rejecting executor.
            setBlockingTaskExecutorOverride(realService, rejectingExecutor);
            setBlockingTaskExecutorOverride(taskExecutionService, rejectingExecutor);

            DefaultClassLoaderService classLoaderService =
                    (DefaultClassLoaderService) server.getClassLoaderService();
            testJar = File.createTempFile("post-publish-partial-submit", ".jar");
            testJar.deleteOnExit();
            URL testJarUrl = testJar.toURI().toURL();
            Set<URL> testJars = Collections.singleton(testJarUrl);

            long testJobId = System.currentTimeMillis();
            location = new TaskGroupLocation(testJobId, 1, 1);
            final TaskGroupLocation failedDeployLocation = location;
            PartialSubmitProbeTask.reset();
            PartialSubmitProbeTask.armCallGate(
                    2L, firstBlockingEnteredCall, firstBlockingInterruptedExit);
            PartialSubmitProbeTask shareTask = new PartialSubmitProbeTask(1L, true);
            PartialSubmitProbeTask firstBlockingTask = new PartialSubmitProbeTask(2L, false);
            PartialSubmitProbeTask secondBlockingTask = new PartialSubmitProbeTask(3L, false);
            PartialSubmitProbeTask unvisitedTailBlockingTask =
                    new PartialSubmitProbeTask(4L, false);

            TaskGroupImmutableInformation info =
                    new TaskGroupImmutableInformation(
                            testJobId,
                            FLAKE_ID_GENERATOR.newId(),
                            TaskGroupType.DEFAULT,
                            location,
                            "partial-blocking-submit-rejection",
                            Arrays.asList(
                                    nodeEngine.getSerializationService().toData(shareTask),
                                    nodeEngine.getSerializationService().toData(firstBlockingTask),
                                    nodeEngine.getSerializationService().toData(secondBlockingTask),
                                    nodeEngine
                                            .getSerializationService()
                                            .toData(unvisitedTailBlockingTask)),
                            Arrays.asList(testJars, testJars, testJars, testJars),
                            Arrays.asList(emptySet(), emptySet(), emptySet(), emptySet()));

            TaskDeployState deployState = taskExecutionService.deployTask(info);
            assertEquals(TaskDeployState.success(), deployState);
            Assertions.assertTrue(
                    acceptedBlockingSubmits.get() >= 2,
                    "test must reach a RejectedExecutionException after a successful blocking submit");
            Assertions.assertFalse(
                    firstBlockingCallGateTimedOut.get(),
                    "first blocking worker must enter call() before the second submit is rejected");
            Assertions.assertTrue(
                    firstBlockingCallGateSatisfied.get(),
                    "first blocking worker must enter call() before the second submit is rejected");

            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertThrows(
                                            TaskGroupContextNotFoundException.class,
                                            () ->
                                                    taskExecutionService.getActiveExecutionContext(
                                                            failedDeployLocation)));
            Assertions.assertFalse(
                    hasCancellationFutureForLocation(realService, failedDeployLocation),
                    "cancellation future must not leak after partial-submit rollback");
            Assertions.assertFalse(
                    threadShareQueueContainsLocation(realService, failedDeployLocation),
                    "cooperative queue must not retain trackers from the failed attempt");
            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            PartialSubmitProbeTask.observedInterruption(),
                                            "orphaned tasks from the failed attempt must observe interruption"));
            Assertions.assertTrue(
                    firstBlockingInterruptedExit.await(10, TimeUnit.SECONDS),
                    "started blocking probe must finish after rollback interruption");
            assertFailedGenerationAccounting(taskExecutionService, failedDeployLocation, 4);
            Assertions.assertFalse(
                    PartialSubmitProbeTask.enteredCall(4L),
                    "unvisited blocking tail must never enter call()");
            Assertions.assertTrue(
                    classLoaderService.queryClassLoaderById(testJobId, testJars).isPresent());
            Assertions.assertEquals(
                    0,
                    classLoaderService.queryClassLoaderReferenceCount(testJobId, testJars),
                    "classloader references must be released by post-publish rollback");
            ConcurrentMap<TaskGroupLocation, TaskGroupContext> finishedExecutionContexts =
                    getField(realService, "finishedExecutionContexts");
            Assertions.assertTrue(
                    finishedExecutionContexts.containsKey(failedDeployLocation),
                    "partial-submit rollback must record the failed generation");

            // Clear the rejecting executor and restore the original thread-share mode before
            // redeploy so the second attempt uses the normal worker pool.
            setBlockingTaskExecutorOverride(realService, null);
            setBlockingTaskExecutorOverride(taskExecutionService, null);
            realService
                    .getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(previousMode);

            ExecutionMarkerTask.reset();
            Task redeployTask = new ExecutionMarkerTask();
            TaskGroupImmutableInformation redeployInfo =
                    new TaskGroupImmutableInformation(
                            testJobId,
                            FLAKE_ID_GENERATOR.newId(),
                            TaskGroupType.DEFAULT,
                            location,
                            "partial-submit-redeploy",
                            Collections.singletonList(
                                    nodeEngine.getSerializationService().toData(redeployTask)),
                            Collections.singletonList(emptySet()),
                            Collections.singletonList(emptySet()));
            Data redeployData = nodeEngine.getSerializationService().toData(redeployInfo);

            // Use deployTask (not deployLocalTask) so this assertion exercises the same
            // executionContexts.containsKey skip branch that permanently blocked redeploy before
            // the rollback fix.
            TaskDeployState redeployState = taskExecutionService.deployTask(redeployData);
            assertEquals(TaskDeployState.success(), redeployState);
            Assertions.assertNotNull(taskExecutionService.getActiveExecutionContext(location));
            await().atMost(10, TimeUnit.SECONDS).until(ExecutionMarkerTask::wasExecuted);
            Assertions.assertTrue(
                    ExecutionMarkerTask.wasExecuted(),
                    "second deployTask must actually execute after partial-submit rollback");
            ExecutionMarkerTask.requestStop();
            taskExecutionService.cancelTaskGroup(location);
        } finally {
            ExecutionMarkerTask.requestStop();
            if (location != null) {
                try {
                    taskExecutionService.cancelTaskGroup(location);
                } catch (Exception ignored) {
                    // location may not be active if setup failed early
                }
            }
            setBlockingTaskExecutorOverride(realService, null);
            setBlockingTaskExecutorOverride(taskExecutionService, null);
            if (rejectingExecutor != null) {
                rejectingExecutor.shutdownNow();
            }
            realService
                    .getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(previousMode);
            if (testJar != null) {
                testJar.delete();
            }
        }
    }

    /**
     * Post-publish rollback with a single-thread blocking pool: the second blocking future is
     * cancelled before its worker enters {@code run()}, while a later submit rejection leaves an
     * unvisited tail. The failed generation must complete via dropped-task accounting.
     */
    @Test
    public void testRollbackAccountsBlockingCancelledBeforeWorkerStarts() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ThreadShareMode previousMode =
                service.getSeaTunnelConfig().getEngineConfig().getTaskExecutionThreadShareMode();
        CountDownLatch firstEnteredCall = new CountDownLatch(1);
        CountDownLatch firstInterruptedExit = new CountDownLatch(1);
        AtomicBoolean firstBlockingCallGateSatisfied = new AtomicBoolean(false);
        AtomicBoolean firstBlockingCallGateTimedOut = new AtomicBoolean(false);
        AtomicInteger acceptedBlockingSubmits = new AtomicInteger();
        ExecutorService singleThreadBlockingExecutor = null;
        TaskGroupLocation location = null;
        try {
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
            singleThreadBlockingExecutor =
                    new ThreadPoolExecutor(
                            1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
                        @Override
                        public Future<?> submit(Runnable task) {
                            if (acceptedBlockingSubmits.getAndIncrement() >= 2) {
                                try {
                                    if (firstEnteredCall.await(10, TimeUnit.SECONDS)) {
                                        firstBlockingCallGateSatisfied.set(true);
                                    } else {
                                        firstBlockingCallGateTimedOut.set(true);
                                    }
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new RejectedExecutionException(e);
                                }
                                throw new RejectedExecutionException(
                                        "reject unvisited blocking tail");
                            }
                            return super.submit(task);
                        }
                    };
            setBlockingTaskExecutorOverride(service, singleThreadBlockingExecutor);
            PartialSubmitProbeTask.reset();
            PartialSubmitProbeTask.armCallGate(10L, firstEnteredCall, firstInterruptedExit);

            location = new TaskGroupLocation(System.currentTimeMillis(), 1, 1);
            TaskGroupDefaultImpl group =
                    new TaskGroupDefaultImpl(
                            location,
                            "cancel-before-start",
                            Arrays.asList(
                                    new PartialSubmitProbeTask(10L, false),
                                    new PartialSubmitProbeTask(11L, false),
                                    new PartialSubmitProbeTask(12L, false)));
            ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
            ClassLoader ctxLoader = Thread.currentThread().getContextClassLoader();
            group.getTasks().forEach(t -> classLoaders.put(t.getTaskID(), ctxLoader));

            service.deployLocalTask(
                    FLAKE_ID_GENERATOR.newId(),
                    group,
                    classLoaders,
                    new ConcurrentHashMap<>(),
                    () -> {},
                    unused -> {});

            Assertions.assertTrue(
                    acceptedBlockingSubmits.get() >= 2,
                    "test must reach a RejectedExecutionException after two blocking submits");
            Assertions.assertFalse(
                    firstBlockingCallGateTimedOut.get(),
                    "first blocking worker must enter call() before the tail submit is rejected");
            Assertions.assertTrue(
                    firstBlockingCallGateSatisfied.get(),
                    "first blocking worker must enter call() before the tail submit is rejected");
            assertFailedGenerationAccounting(service, location, 3);
            Assertions.assertFalse(PartialSubmitProbeTask.enteredCall(11L));
            Assertions.assertFalse(PartialSubmitProbeTask.enteredCall(12L));
            Assertions.assertTrue(firstInterruptedExit.await(10, TimeUnit.SECONDS));
        } finally {
            if (location != null) {
                try {
                    service.cancelTaskGroup(location);
                } catch (Exception ignored) {
                }
            }
            setBlockingTaskExecutorOverride(service, null);
            if (singleThreadBlockingExecutor != null) {
                singleThreadBlockingExecutor.shutdownNow();
            }
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(previousMode);
            PartialSubmitProbeTask.reset();
        }
    }

    private static void assertFailedGenerationAccounting(
            TaskExecutionService service, TaskGroupLocation location, int expectedTaskCount) {
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            java.util.concurrent.CompletableFuture<TaskExecutionState>
                                    resultFuture = service.lastLocalDeployResultFuture;
                            Assertions.assertNotNull(resultFuture, "deploy result future");
                            Assertions.assertTrue(resultFuture.isDone());
                            TaskExecutionState state = resultFuture.getNow(null);
                            Assertions.assertNotNull(state);
                            Assertions.assertEquals(location, state.getTaskGroupLocation());
                            Assertions.assertEquals(FAILED, state.getExecutionState());

                            TaskExecutionService.TaskGroupExecutionTracker tracker =
                                    service.lastLocalDeployExecutionTrackerForTests;
                            Assertions.assertNotNull(tracker, "failed-generation tracker");
                            Assertions.assertEquals(
                                    0,
                                    tracker.completionLatchRemainingForTests(),
                                    "completion latch must reach zero after dropped-task accounting");
                            Assertions.assertEquals(
                                    expectedTaskCount,
                                    tracker.tasksReportedDoneCountForTests(),
                                    "each task in the failed generation must report taskDone once");
                        });
    }

    /**
     * Initialized cooperative removed from the queue must be closed during rollback even when
     * {@link Task#close()} throws; rollback bookkeeping must still finish and allow redeploy.
     */
    @Test
    public void testRollbackSurvivesCooperativeCloseFailureAndAllowsRedeploy() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ThreadShareMode previousMode =
                service.getSeaTunnelConfig().getEngineConfig().getTaskExecutionThreadShareMode();
        final String failureMessage = "fail after cooperative enqueue";
        TaskGroupLocation location = new TaskGroupLocation(System.currentTimeMillis(), 1, 1);
        CloseThrowingCooperativeTask.reset();
        Task cooperative = new CloseThrowingCooperativeTask();
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location, "cooperative-close-failure", Lists.newArrayList(cooperative)) {
                    @Override
                    public void setTasksContext(Map<Long, TaskExecutionContext> contexts) {
                        throw new IllegalStateException(failureMessage);
                    }
                };
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(cooperative.getTaskID(), Thread.currentThread().getContextClassLoader());
        CountDownLatch holdAfterDequeue = new CountDownLatch(1);
        service.cooperativeWorkerAfterDequeueGateForTests = holdAfterDequeue;
        try {
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.PART);
            service.deployLocalTask(
                    FLAKE_ID_GENERATOR.newId(),
                    group,
                    classLoaders,
                    new ConcurrentHashMap<>(),
                    () -> {},
                    unused -> {});

            assertFailedGenerationAccounting(service, location, 1);
            Assertions.assertEquals(
                    1,
                    CloseThrowingCooperativeTask.closeAttempts(),
                    "queued cooperative close must be attempted exactly once");
            TaskExecutionState state = service.lastLocalDeployResultFuture.getNow(null);
            Assertions.assertTrue(state.getThrowableMsg().contains(failureMessage));
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> service.getActiveExecutionContext(location));

            AtomicBoolean redeployTaskStarted = new AtomicBoolean();
            Task redeployTask =
                    new TestTask(new AtomicBoolean(false), 50, false) {
                        @Override
                        public ProgressState call() {
                            redeployTaskStarted.set(true);
                            return ProgressState.DONE;
                        }
                    };
            TaskGroupDefaultImpl redeployGroup =
                    new TaskGroupDefaultImpl(
                            location,
                            "cooperative-close-failure-redeploy",
                            Lists.newArrayList(redeployTask));
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
            deployLocalTask(service, redeployGroup);
            await().atMost(10, TimeUnit.SECONDS).until(redeployTaskStarted::get);
            Assertions.assertTrue(
                    redeployTaskStarted.get(),
                    "redeploy must execute after rollback survived cooperative close failure");
            service.cancelTaskGroup(location);
        } finally {
            holdAfterDequeue.countDown();
            service.cooperativeWorkerAfterDequeueGateForTests = null;
            CloseThrowingCooperativeTask.reset();
            try {
                service.cancelTaskGroup(location);
            } catch (Exception ignored) {
            }
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(previousMode);
        }
    }

    /**
     * When rollback marks a blocking task dropped before {@code init()}, the worker must not run
     * {@code call()} on that task after the post-claim test gate is released.
     */
    @Test
    public void testRollbackOwnershipDroppedBlockingSkipsCallAfterClaimGate() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ThreadShareMode previousMode =
                service.getSeaTunnelConfig().getEngineConfig().getTaskExecutionThreadShareMode();
        CountDownLatch holdAfterClaim = new CountDownLatch(1);
        service.blockingWorkerAfterClaimGateForTests = holdAfterClaim;
        TaskGroupLocation location = new TaskGroupLocation(System.currentTimeMillis(), 1, 1);
        OwnershipProbeBlockingTask.reset();
        Task blocking = new OwnershipProbeBlockingTask();
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location, "ownership-claim-gate", Lists.newArrayList(blocking)) {
                    @Override
                    public void setTasksContext(Map<Long, TaskExecutionContext> contexts) {
                        throw new IllegalStateException("fail after blocking worker claimed");
                    }
                };
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(blocking.getTaskID(), Thread.currentThread().getContextClassLoader());
        try {
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
            service.deployLocalTask(
                    FLAKE_ID_GENERATOR.newId(),
                    group,
                    classLoaders,
                    new ConcurrentHashMap<>(),
                    () -> {},
                    unused -> {});

            assertFailedGenerationAccounting(service, location, 1);
            Assertions.assertFalse(
                    OwnershipProbeBlockingTask.enteredCall(),
                    "dropped generation must not reach call() after failed publish");
        } finally {
            holdAfterClaim.countDown();
            service.blockingWorkerAfterClaimGateForTests = null;
            OwnershipProbeBlockingTask.reset();
            try {
                service.cancelTaskGroup(location);
            } catch (Exception ignored) {
            }
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(previousMode);
        }
    }

    @Test
    public void testSuppressCleanupFailureSkipsSelfSuppression() {
        RuntimeException root = new RuntimeException("deployment root");
        TaskExecutionService.suppressCleanupFailure(root, root);
        Assertions.assertEquals(0, root.getSuppressed().length);
        RuntimeException other = new RuntimeException("cleanup");
        TaskExecutionService.suppressCleanupFailure(root, other);
        Assertions.assertEquals(1, root.getSuppressed().length);
        Assertions.assertSame(other, root.getSuppressed()[0]);
    }

    /**
     * Rollback must be able to claim a blocking task dropped before the worker reaches {@link
     * TaskGroupExecutionTracker#tryMarkRunning(long)}.
     */
    @Test
    public void testRollbackMarksDroppedBeforeBlockingOwnershipClaim() throws Exception {
        TaskExecutionService realService = server.getTaskExecutionService();
        ThreadShareMode previousMode =
                realService
                        .getSeaTunnelConfig()
                        .getEngineConfig()
                        .getTaskExecutionThreadShareMode();
        CountDownLatch beforeClaim = new CountDownLatch(1);
        realService.blockingWorkerBeforeClaimGateForTests = beforeClaim;
        OwnershipProbeBlockingTask.reset();
        Task firstBlocking = new OwnershipProbeBlockingTask(1L);
        Task secondBlocking = new OwnershipProbeBlockingTask(2L);
        TaskGroupLocation location = new TaskGroupLocation(System.currentTimeMillis(), 1, 1);
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location,
                        "before-claim-rollback",
                        Lists.newArrayList(firstBlocking, secondBlocking));
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(1L, Thread.currentThread().getContextClassLoader());
        classLoaders.put(2L, Thread.currentThread().getContextClassLoader());
        AtomicInteger submitCount = new AtomicInteger();
        ExecutorService rejecting = null;
        rejecting =
                new ThreadPoolExecutor(
                        2, 2, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
                    @Override
                    public Future<?> submit(Runnable task) {
                        if (submitCount.getAndIncrement() >= 1) {
                            throw new RejectedExecutionException(
                                    "reject while first worker waits before claim");
                        }
                        return super.submit(task);
                    }
                };
        try {
            realService
                    .getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
            setBlockingTaskExecutorOverride(realService, rejecting);
            PassiveCompletableFuture<TaskExecutionState> failed =
                    realService.deployLocalTask(
                            FLAKE_ID_GENERATOR.newId(),
                            group,
                            classLoaders,
                            new ConcurrentHashMap<>(),
                            () -> {},
                            unused -> {});
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(failed.isDone()));
            assertEquals(FAILED, failed.get().getExecutionState());
            assertFailedGenerationAccounting(realService, location, 2);
            Assertions.assertFalse(
                    OwnershipProbeBlockingTask.enteredCall(1L),
                    "task dropped before RUNNING must not reach call()");
            Assertions.assertFalse(
                    OwnershipProbeBlockingTask.enteredInit(1L),
                    "task dropped before RUNNING must not reach init()");
            Assertions.assertFalse(OwnershipProbeBlockingTask.enteredCall(2L));
        } finally {
            beforeClaim.countDown();
            realService.blockingWorkerBeforeClaimGateForTests = null;
            setBlockingTaskExecutorOverride(realService, null);
            if (rejecting != null) {
                rejecting.shutdownNow();
                try {
                    Assertions.assertTrue(
                            rejecting.awaitTermination(10, TimeUnit.SECONDS),
                            "owned rejecting executor must terminate");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            OwnershipProbeBlockingTask.reset();
            try {
                realService.cancelTaskGroup(location);
            } catch (Exception ignored) {
            }
            realService
                    .getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(previousMode);
        }
    }

    /**
     * Rollback accounting must not invoke {@link Task#close()} while a cooperative worker is still
     * inside {@code call()}.
     */
    @Test
    public void testRollbackDoesNotCloseCooperativeTaskDuringCall() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ThreadShareMode previousMode =
                service.getSeaTunnelConfig().getEngineConfig().getTaskExecutionThreadShareMode();
        TaskGroupLocation location = new TaskGroupLocation(System.currentTimeMillis(), 1, 1);
        InCallCooperativeTask.reset();
        Task cooperative = new InCallCooperativeTask();
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location, "in-call-rollback", Lists.newArrayList(cooperative)) {
                    @Override
                    public void setTasksContext(Map<Long, TaskExecutionContext> contexts) {
                        await().atMost(10, TimeUnit.SECONDS)
                                .untilAsserted(
                                        () ->
                                                Assertions.assertTrue(
                                                        InCallCooperativeTask.inCall()));
                        throw new IllegalStateException(
                                "failed while cooperative worker in call()");
                    }
                };
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(cooperative.getTaskID(), Thread.currentThread().getContextClassLoader());
        try {
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.PART);
            service.deployLocalTask(
                    FLAKE_ID_GENERATOR.newId(),
                    group,
                    classLoaders,
                    new ConcurrentHashMap<>(),
                    () -> {},
                    unused -> {});
            assertFailedGenerationAccounting(service, location, 1);
            Assertions.assertFalse(
                    InCallCooperativeTask.closeInvokedDuringCall(),
                    "rollback must not close while cooperative call() is active");
            InCallCooperativeTask.releaseCall();
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            InCallCooperativeTask.closeAttempts(),
                                            "RUNNING owner must close exactly once after rollback"));
        } finally {
            InCallCooperativeTask.releaseCall();
            InCallCooperativeTask.reset();
            try {
                service.cancelTaskGroup(location);
            } catch (Exception ignored) {
            }
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(previousMode);
        }
    }

    /**
     * A cooperative task that already closed inside {@code call()} and then returned DONE must not
     * be closed again when the group exception is set. That exception is the same flag a sibling
     * failure sets. The generation's classloaders are still released.
     */
    @Test
    public void testCooperativeDoneAfterOwnCloseIsNotClosedAgain() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ThreadShareMode previousMode =
                service.getSeaTunnelConfig().getEngineConfig().getTaskExecutionThreadShareMode();
        TaskGroupLocation location = new TaskGroupLocation(System.currentTimeMillis(), 1, 1);
        SelfClosingCooperativeTask cooperative = new SelfClosingCooperativeTask();
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location, "self-close-then-done", Lists.newArrayList(cooperative)) {
                    @Override
                    public void setTasksContext(Map<Long, TaskExecutionContext> contexts) {
                        await().atMost(10, TimeUnit.SECONDS)
                                .untilAsserted(() -> Assertions.assertTrue(cooperative.inCall()));
                        throw new IllegalStateException(
                                "group failed while cooperative task was in call()");
                    }
                };
        File testJar = File.createTempFile("self-close-then-done", ".jar");
        testJar.deleteOnExit();
        Set<URL> testJars = Collections.singleton(testJar.toURI().toURL());
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();
        ClassLoader classLoader = classLoaderService.getClassLoader(location.getJobId(), testJars);
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(cooperative.getTaskID(), classLoader);
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
        jars.put(cooperative.getTaskID(), testJars);
        Assertions.assertEquals(
                1,
                classLoaderService.queryClassLoaderReferenceCount(location.getJobId(), testJars));
        try {
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.PART);
            service.deployLocalTask(
                    FLAKE_ID_GENERATOR.newId(), group, classLoaders, jars, () -> {}, unused -> {});
            cooperative.releaseCall();
            assertFailedGenerationAccounting(service, location, 1);
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            cooperative.closeAttempts(),
                                            "a DONE call that already closed must not be closed again"));
            Assertions.assertEquals(
                    0,
                    classLoaderService.queryClassLoaderReferenceCount(
                            location.getJobId(), testJars),
                    "generation classloader references must be released");
            Assertions.assertTrue(
                    service.lastLocalDeployExecutionTrackerForTests.classLoadersReleasedForTests(),
                    "generation loader maps must be cleared");
            Assertions.assertEquals(1, cooperative.closeAttempts());
        } finally {
            cooperative.releaseCall();
            try {
                service.cancelTaskGroup(location);
            } catch (Exception ignored) {
            }
            service.getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(previousMode);
            testJar.delete();
        }
    }

    /**
     * One blocking worker fails in {@code init()} while a later worker is still being submitted.
     * Cleanup must not iterate a half-published future list, and deployment must still finish as
     * FAILED instead of hanging on the startup latch.
     */
    @Test
    public void testBlockingInitFailureDuringSubmitCompletesAsFailed() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        ExecutorService originalExecutor = service.blockingTaskExecutorOverride;
        CountDownLatch failFirstTask = new CountDownLatch(1);
        CountDownLatch firstTaskClosed = new CountDownLatch(1);
        CountDownLatch enteredInit = new CountDownLatch(1);
        CountDownLatch allowLaterSubmit = new CountDownLatch(1);
        AtomicBoolean firstWorkerInitObserved = new AtomicBoolean(false);
        AtomicBoolean laterSubmitAllowed = new AtomicBoolean(false);
        AtomicInteger submitted = new AtomicInteger();
        ExecutorService workers = Executors.newCachedThreadPool();
        ExecutorService rejecting =
                new ThreadPoolExecutor(
                        0,
                        Integer.MAX_VALUE,
                        60L,
                        TimeUnit.SECONDS,
                        new SynchronousQueue<>(),
                        runnable -> {
                            Thread thread = new Thread(runnable, "init-failure-during-submit");
                            thread.setDaemon(true);
                            return thread;
                        }) {
                    @Override
                    public Future<?> submit(Runnable task) {
                        int index = submitted.getAndIncrement();
                        if (index == 0) {
                            Future<?> future = workers.submit(task);
                            try {
                                if (enteredInit.await(10, TimeUnit.SECONDS)) {
                                    firstWorkerInitObserved.set(true);
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RejectedExecutionException(e);
                            }
                            return future;
                        }
                        try {
                            if (allowLaterSubmit.await(10, TimeUnit.SECONDS)) {
                                laterSubmitAllowed.set(true);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RejectedExecutionException(e);
                        }
                        return workers.submit(task);
                    }
                };
        TaskGroupLocation location = newTaskGroupLocation();
        String failureMessage = "init failed while later workers are still being submitted";
        AtomicBoolean closed = new AtomicBoolean();
        Task failingTask =
                new TestTask(new AtomicBoolean(true), 0, false) {
                    @Override
                    public void init() throws Exception {
                        enteredInit.countDown();
                        failFirstTask.await();
                        throw new IllegalStateException(failureMessage);
                    }

                    @Override
                    public void close() {
                        closed.set(true);
                        firstTaskClosed.countDown();
                    }
                };
        Task laterTask = new TestTask(new AtomicBoolean(true), 0, false);
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location,
                        "init-failure-during-submit",
                        Lists.newArrayList(failingTask, laterTask));
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        for (Task task : group.getTasks()) {
            classLoaders.put(task.getTaskID(), Thread.currentThread().getContextClassLoader());
        }
        setBlockingTaskExecutorOverride(service, rejecting);
        ExecutorService deployer = Executors.newSingleThreadExecutor();
        Future<PassiveCompletableFuture<TaskExecutionState>> deployment = null;
        try {
            deployment =
                    deployer.submit(
                            () ->
                                    service.deployLocalTask(
                                            FLAKE_ID_GENERATOR.newId(),
                                            group,
                                            classLoaders,
                                            new ConcurrentHashMap<>(),
                                            () -> {},
                                            failure -> {}));
            assertTrue(enteredInit.await(10, TimeUnit.SECONDS));
            failFirstTask.countDown();
            assertTrue(firstTaskClosed.await(10, TimeUnit.SECONDS));
            allowLaterSubmit.countDown();
            TaskExecutionState result =
                    deployment.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
            assertEquals(FAILED, result.getExecutionState());
            assertTrue(result.getThrowableMsg().contains(failureMessage));
            assertTrue(closed.get());
            assertTrue(firstWorkerInitObserved.get());
            assertTrue(laterSubmitAllowed.get());
        } finally {
            failFirstTask.countDown();
            allowLaterSubmit.countDown();
            if (deployment != null) {
                deployment.cancel(true);
            }
            service.cancelTaskGroup(location);
            rejecting.shutdownNow();
            workers.shutdownNow();
            deployer.shutdownNow();
            setBlockingTaskExecutorOverride(service, originalExecutor);
        }
    }

    /**
     * A blocking worker that starts after cancellation was already requested must still close. The
     * rollback early-return is only for a cleared context, not for ordinary {@code isCancel}.
     */
    @Test
    public void testBlockingWorkerStartedAfterCancelStillCloses() throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        CountDownLatch enteredInit = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        CountDownLatch releaseInit = new CountDownLatch(1);
        TaskGroupLocation location = newTaskGroupLocation();
        Task task =
                new TestTask(new AtomicBoolean(true), 0, false) {
                    @Override
                    public void init() throws Exception {
                        enteredInit.countDown();
                        releaseInit.await();
                    }

                    @Override
                    public void close() {
                        closed.countDown();
                    }
                };
        TaskGroup group =
                new TaskGroupDefaultImpl(location, "cancel-before-close", Lists.newArrayList(task));
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(task.getTaskID(), Thread.currentThread().getContextClassLoader());
        PassiveCompletableFuture<TaskExecutionState> future =
                service.deployLocalTask(
                        FLAKE_ID_GENERATOR.newId(),
                        group,
                        classLoaders,
                        new ConcurrentHashMap<>(),
                        () -> {},
                        failure -> {});
        try {
            assertTrue(enteredInit.await(10, TimeUnit.SECONDS));
            service.cancelTaskGroup(location);
            releaseInit.countDown();
            assertTrue(closed.await(10, TimeUnit.SECONDS));
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(CANCELED, future.get().getExecutionState()));
        } finally {
            releaseInit.countDown();
            service.cancelTaskGroup(location);
        }
    }

    /**
     * A group of only blocking tasks whose deploy fails after the workers are already running must
     * finish FAILED, not CANCELED. The workers stay blocked until rollback interrupts them, so
     * taskDone cannot observe a clean completion before the failure is recorded.
     */
    @Test
    public void testAllBlockingDeployFailureAfterWorkersStartedCompletesAsFailed()
            throws Exception {
        TaskExecutionService service = server.getTaskExecutionService();
        CountDownLatch enteredCall = new CountDownLatch(2);
        CountDownLatch releaseCall = new CountDownLatch(1);
        TaskGroupLocation location = newTaskGroupLocation();
        String failureMessage = "setTasksContext failed after blocking workers started";
        Task task =
                new TestTask(new AtomicBoolean(true), 0, false) {
                    @Override
                    public ProgressState call() {
                        enteredCall.countDown();
                        try {
                            releaseCall.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return ProgressState.DONE;
                    }
                };
        Task secondTask =
                new TestTask(new AtomicBoolean(true), 0, false) {
                    @Override
                    public ProgressState call() {
                        enteredCall.countDown();
                        try {
                            releaseCall.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return ProgressState.DONE;
                    }
                };
        TaskGroup group =
                new TaskGroupDefaultImpl(
                        location, "all-blocking", Lists.newArrayList(task, secondTask)) {
                    @Override
                    public void setTasksContext(Map<Long, TaskExecutionContext> contexts) {
                        throw new IllegalStateException(failureMessage);
                    }
                };
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        classLoaders.put(task.getTaskID(), Thread.currentThread().getContextClassLoader());
        classLoaders.put(secondTask.getTaskID(), Thread.currentThread().getContextClassLoader());
        ExecutorService deployer = Executors.newSingleThreadExecutor();
        Future<PassiveCompletableFuture<TaskExecutionState>> deployment = null;
        try {
            deployment =
                    deployer.submit(
                            () ->
                                    service.deployLocalTask(
                                            FLAKE_ID_GENERATOR.newId(),
                                            group,
                                            classLoaders,
                                            new ConcurrentHashMap<>(),
                                            () -> {},
                                            failure -> {}));
            // deployLocalTask submits workers before setTasksContext. Wait until both are inside
            // call(), then let only the rollback's cancel(true) interrupt them. Releasing them
            // from the test body can let taskDone observe a clean DONE before the failure is
            // recorded and report FINISHED.
            assertTrue(enteredCall.await(10, TimeUnit.SECONDS));
            TaskExecutionState result =
                    deployment.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
            assertEquals(FAILED, result.getExecutionState());
            assertTrue(result.getThrowableMsg().contains(failureMessage));
        } finally {
            releaseCall.countDown();
            if (deployment != null) {
                deployment.cancel(true);
            }
            deployer.shutdownNow();
            service.cancelTaskGroup(location);
        }
    }

    private static void setBlockingTaskExecutorOverride(
            TaskExecutionService taskExecutionService, ExecutorService override) {
        taskExecutionService.blockingTaskExecutorOverride = override;
    }

    @SuppressWarnings("unchecked")
    private static boolean hasCancellationFutureForLocation(
            TaskExecutionService taskExecutionService, TaskGroupLocation location)
            throws Exception {
        Field field = TaskExecutionService.class.getDeclaredField("cancellationFutures");
        field.setAccessible(true);
        ConcurrentMap<TaskGroupContext, ?> map =
                (ConcurrentMap<TaskGroupContext, ?>) field.get(taskExecutionService);
        return map.keySet().stream()
                .anyMatch(
                        context -> location.equals(context.getTaskGroup().getTaskGroupLocation()));
    }

    @SuppressWarnings("unchecked")
    private static boolean threadShareQueueContainsLocation(
            TaskExecutionService taskExecutionService, TaskGroupLocation location)
            throws Exception {
        Field queueField = TaskExecutionService.class.getDeclaredField("threadShareTaskQueue");
        queueField.setAccessible(true);
        BlockingDeque<TaskTracker> queue =
                (BlockingDeque<TaskTracker>) queueField.get(taskExecutionService);
        Field taskGroupField =
                TaskExecutionService.TaskGroupExecutionTracker.class.getDeclaredField("taskGroup");
        taskGroupField.setAccessible(true);
        for (TaskTracker tracker : queue) {
            TaskGroup taskGroup = (TaskGroup) taskGroupField.get(tracker.taskGroupExecutionTracker);
            if (location.equals(taskGroup.getTaskGroupLocation())) {
                return true;
            }
        }
        return false;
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

    /**
     * Regression for the classloader-release race flagged in apache/seatunnel#12218: rollback and
     * normal completion must not both call {@code ClassLoaderService#releaseClassLoader} for the
     * same context, because the service's ref count is shared across task groups in the same job.
     */
    @Test
    public void testTaskGroupContextClassLoaderReleaseClaimIsAtomic() throws Exception {
        TaskGroupLocation location = newTaskGroupLocation();
        TaskGroup taskGroup =
                new TaskGroupDefaultImpl(
                        location,
                        "classloader-claim",
                        Lists.newArrayList(new TestTask(new AtomicBoolean(true), 0, true)));
        File testJar = File.createTempFile("classloader-claim", ".jar");
        testJar.deleteOnExit();
        Set<URL> testJars = Collections.singleton(testJar.toURI().toURL());
        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
        long taskId = taskGroup.getTasks().iterator().next().getTaskID();
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();
        ClassLoader classLoader = classLoaderService.getClassLoader(location.getJobId(), testJars);
        classLoaders.put(taskId, classLoader);
        jars.put(taskId, testJars);
        // Sibling task group in the same job holding the same connector jars (shared ref count).
        classLoaderService.getClassLoader(location.getJobId(), testJars);
        assertEquals(
                2,
                classLoaderService.queryClassLoaderReferenceCount(location.getJobId(), testJars));

        TaskGroupContext context =
                new TaskGroupContext(FLAKE_ID_GENERATOR.newId(), taskGroup, classLoaders, jars);

        // Two threads must race the CAS itself. A second sequential call would also return null
        // after jars is cleared, so it would stay green if the AtomicBoolean were removed.
        CyclicBarrier start = new CyclicBarrier(2);
        ExecutorService racers = Executors.newFixedThreadPool(2);
        Map<Long, Collection<URL>> claimed;
        try {
            List<Future<Map<Long, Collection<URL>>>> claims = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                claims.add(
                        racers.submit(
                                () -> {
                                    start.await(10, TimeUnit.SECONDS);
                                    return context.claimJarsForClassLoaderRelease();
                                }));
            }
            List<Map<Long, Collection<URL>>> results = new ArrayList<>();
            for (Future<Map<Long, Collection<URL>>> claim : claims) {
                results.add(claim.get(10, TimeUnit.SECONDS));
            }
            assertEquals(
                    1,
                    results.stream().filter(Objects::nonNull).count(),
                    "exactly one racer may claim classloader release");
            claimed = results.stream().filter(Objects::nonNull).findFirst().get();
        } finally {
            racers.shutdownNow();
        }
        Assertions.assertNull(context.getClassLoaders());
        Assertions.assertNull(context.getJars());
        Assertions.assertNull(
                context.claimJarsForClassLoaderRelease(),
                "a later claim must no-op so rollback and recycleClassLoader cannot double-release");

        for (Collection<URL> claimedJars : claimed.values()) {
            classLoaderService.releaseClassLoader(location.getJobId(), claimedJars);
        }
        // Only one decrement: sibling task group must still keep the classloader alive.
        assertEquals(
                1,
                classLoaderService.queryClassLoaderReferenceCount(location.getJobId(), testJars));
        Assertions.assertTrue(
                classLoaderService.queryClassLoaderById(location.getJobId(), testJars).isPresent());

        classLoaderService.releaseClassLoader(location.getJobId(), testJars);
        assertEquals(
                0,
                classLoaderService.queryClassLoaderReferenceCount(location.getJobId(), testJars));
    }

    @Test
    public void testRecycleClassLoaderAfterRollbackClaimDoesNotDoubleRelease() throws Exception {
        TaskExecutionService taskExecutionService = server.getTaskExecutionService();
        TaskGroupLocation location = newTaskGroupLocation();
        Task task = new TestTask(new AtomicBoolean(true), 0, true);
        TaskGroup taskGroup =
                new TaskGroupDefaultImpl(
                        location, "rollback-then-recycle", Lists.newArrayList(task));
        File testJar = File.createTempFile("rollback-then-recycle", ".jar");
        testJar.deleteOnExit();
        Set<URL> testJars = Collections.singleton(testJar.toURI().toURL());
        DefaultClassLoaderService classLoaderService =
                (DefaultClassLoaderService) server.getClassLoaderService();
        ClassLoader classLoader = classLoaderService.getClassLoader(location.getJobId(), testJars);
        // Shared job-scoped ref as if another healthy task group still holds the jars.
        classLoaderService.getClassLoader(location.getJobId(), testJars);
        assertEquals(
                2,
                classLoaderService.queryClassLoaderReferenceCount(location.getJobId(), testJars));

        ConcurrentHashMap<Long, ClassLoader> classLoaders = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
        classLoaders.put(task.getTaskID(), classLoader);
        jars.put(task.getTaskID(), testJars);
        TaskGroupContext context =
                new TaskGroupContext(FLAKE_ID_GENERATOR.newId(), taskGroup, classLoaders, jars);
        CompletableFuture<Void> cancellationFuture = new CompletableFuture<>();
        CompletableFuture<TaskExecutionState> resultFuture = new CompletableFuture<>();
        TaskExecutionService.TaskGroupExecutionTracker tracker =
                taskExecutionService
                .new TaskGroupExecutionTracker(cancellationFuture, context, resultFuture);

        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        ConcurrentMap<TaskGroupContext, CompletableFuture<Void>> cancellationFutures =
                getField(taskExecutionService, "cancellationFutures");
        executionContexts.put(location, context);
        cancellationFutures.put(context, cancellationFuture);

        try {
            // Same claim the post-publish rollback uses, without binding the test to a private
            // name.
            taskExecutionService.releaseClassLoadersOnce(location, context);
            assertEquals(
                    1,
                    classLoaderService.queryClassLoaderReferenceCount(
                            location.getJobId(), testJars));

            // Normal completion path must observe the claim and must not decrement again.
            tracker.taskDone(task);
            assertEquals(
                    1,
                    classLoaderService.queryClassLoaderReferenceCount(
                            location.getJobId(), testJars));
            Assertions.assertTrue(
                    classLoaderService
                            .queryClassLoaderById(location.getJobId(), testJars)
                            .isPresent());
            assertEquals(FINISHED, resultFuture.get().getExecutionState());
        } finally {
            executionContexts.remove(location);
            cancellationFutures.remove(context);
            classLoaderService.releaseClassLoader(location.getJobId(), testJars);
        }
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
        // Prefer doReturn(...) so stubbing does not invoke the mocked method.
        Mockito.doReturn(false).when(future).isDone();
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

    private static class OwnershipProbeBlockingTask extends TestTask {

        private static final Set<Long> TASKS_THAT_ENTERED_INIT = ConcurrentHashMap.newKeySet();
        private static final Set<Long> TASKS_THAT_ENTERED_CALL = ConcurrentHashMap.newKeySet();

        private final long taskId;

        OwnershipProbeBlockingTask() {
            this(1L);
        }

        OwnershipProbeBlockingTask(long taskId) {
            super(new AtomicBoolean(false), 50, false);
            this.taskId = taskId;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        static void reset() {
            TASKS_THAT_ENTERED_INIT.clear();
            TASKS_THAT_ENTERED_CALL.clear();
        }

        static boolean enteredCall() {
            return !TASKS_THAT_ENTERED_CALL.isEmpty();
        }

        static boolean enteredCall(long taskId) {
            return TASKS_THAT_ENTERED_CALL.contains(taskId);
        }

        static boolean enteredInit(long taskId) {
            return TASKS_THAT_ENTERED_INIT.contains(taskId);
        }

        @Override
        public void init() throws Exception {
            TASKS_THAT_ENTERED_INIT.add(getTaskID());
            super.init();
        }

        @Override
        public ProgressState call() {
            TASKS_THAT_ENTERED_CALL.add(getTaskID());
            return super.call();
        }
    }

    private static class InCallCooperativeTask extends TestTask {

        private static final AtomicBoolean IN_CALL = new AtomicBoolean();
        private static final AtomicBoolean CLOSE_DURING_CALL = new AtomicBoolean();
        private static final AtomicInteger CLOSE_ATTEMPTS = new AtomicInteger();
        private static volatile CountDownLatch holdInCall = new CountDownLatch(1);
        private static final CountDownLatch ENTERED_CALL = new CountDownLatch(1);

        InCallCooperativeTask() {
            super(new AtomicBoolean(false), 50, true);
        }

        static void reset() {
            IN_CALL.set(false);
            CLOSE_DURING_CALL.set(false);
            CLOSE_ATTEMPTS.set(0);
            holdInCall = new CountDownLatch(1);
        }

        static boolean closeInvokedDuringCall() {
            return CLOSE_DURING_CALL.get();
        }

        static int closeAttempts() {
            return CLOSE_ATTEMPTS.get();
        }

        static void releaseCall() {
            holdInCall.countDown();
        }

        static boolean inCall() {
            return IN_CALL.get();
        }

        @Override
        public ProgressState call() {
            IN_CALL.set(true);
            try {
                holdInCall.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                IN_CALL.set(false);
            }
            return ProgressState.DONE;
        }

        @Override
        public void close() throws IOException {
            if (IN_CALL.get()) {
                CLOSE_DURING_CALL.set(true);
                return;
            }
            CLOSE_ATTEMPTS.incrementAndGet();
            super.close();
        }
    }

    /**
     * Closes itself before DONE. {@link #close()} counts every entry so a second worker close fails
     * the test. {@link #resourcesClosed()} reports the close the worker is required to honor.
     */
    private static class SelfClosingCooperativeTask extends TestTask {

        private final AtomicInteger closeAttempts = new AtomicInteger();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AtomicBoolean inCall = new AtomicBoolean();
        private final CountDownLatch holdInCall = new CountDownLatch(1);

        SelfClosingCooperativeTask() {
            super(new AtomicBoolean(false), 50, true);
        }

        boolean inCall() {
            return inCall.get();
        }

        int closeAttempts() {
            return closeAttempts.get();
        }

        void releaseCall() {
            holdInCall.countDown();
        }

        @Override
        public boolean resourcesClosed() {
            return closed.get();
        }

        @Override
        public ProgressState call() {
            inCall.set(true);
            try {
                holdInCall.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                inCall.set(false);
            }
            close();
            return ProgressState.DONE;
        }

        @Override
        public void close() {
            closeAttempts.incrementAndGet();
            closed.set(true);
        }
    }

    private static class CloseThrowingCooperativeTask extends TestTask {

        private static final AtomicInteger CLOSE_ATTEMPTS = new AtomicInteger();

        CloseThrowingCooperativeTask() {
            super(new AtomicBoolean(false), 50, true);
        }

        static void reset() {
            CLOSE_ATTEMPTS.set(0);
        }

        static int closeAttempts() {
            return CLOSE_ATTEMPTS.get();
        }

        @Override
        public void close() {
            CLOSE_ATTEMPTS.incrementAndGet();
            throw new RuntimeException("simulated close failure during rollback");
        }
    }

    /**
     * Marks that {@link #call()} ran so tests can prove a redeploy actually started execution.
     *
     * <p>Uses a static execution flag because Hazelcast serialization creates a new task instance;
     * the flag must remain visible to the test thread after deserialize.
     */
    private static class ExecutionMarkerTask implements Task, java.io.Serializable {

        private static final long serialVersionUID = 1L;

        private static final AtomicBoolean EXECUTED = new AtomicBoolean(false);
        private static final AtomicBoolean STOP = new AtomicBoolean(false);

        private static void reset() {
            EXECUTED.set(false);
            STOP.set(false);
        }

        private static void requestStop() {
            STOP.set(true);
        }

        private static boolean wasExecuted() {
            return EXECUTED.get();
        }

        @Override
        public ProgressState call() {
            EXECUTED.set(true);
            if (STOP.get()) {
                return ProgressState.DONE;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return ProgressState.DONE;
            }
            return ProgressState.MADE_PROGRESS;
        }

        @Override
        public Long getTaskID() {
            return 2L;
        }

        @Override
        public boolean isThreadsShare() {
            return true;
        }
    }

    /**
     * Probe task used to exercise mixed thread-share / blocking submission under PART mode. Static
     * call counter survives Hazelcast deserialize so the test can detect orphaned execution.
     */
    private static class PartialSubmitProbeTask implements Task, java.io.Serializable {

        private static final long serialVersionUID = 1L;

        private static final AtomicInteger CALL_COUNT = new AtomicInteger();
        private static final Set<Long> TASKS_THAT_ENTERED_CALL = ConcurrentHashMap.newKeySet();
        private static final AtomicBoolean STOP = new AtomicBoolean();
        private static final AtomicBoolean INTERRUPTED = new AtomicBoolean();
        private static final AtomicReference<CountDownLatch> FIRST_BLOCKING_CALL_ENTERED =
                new AtomicReference<>();
        private static final AtomicReference<CountDownLatch> FIRST_BLOCKING_INTERRUPT_EXIT =
                new AtomicReference<>();
        private static long firstBlockingTaskIdForGate = -1L;

        private final long taskId;
        private final boolean threadsShare;

        private PartialSubmitProbeTask(long taskId, boolean threadsShare) {
            this.taskId = taskId;
            this.threadsShare = threadsShare;
        }

        private static void armCallGate(
                long blockingTaskId, CountDownLatch enteredCall, CountDownLatch interruptedExit) {
            firstBlockingTaskIdForGate = blockingTaskId;
            FIRST_BLOCKING_CALL_ENTERED.set(enteredCall);
            FIRST_BLOCKING_INTERRUPT_EXIT.set(interruptedExit);
        }

        private static void reset() {
            CALL_COUNT.set(0);
            TASKS_THAT_ENTERED_CALL.clear();
            STOP.set(false);
            INTERRUPTED.set(false);
            firstBlockingTaskIdForGate = -1L;
            FIRST_BLOCKING_CALL_ENTERED.set(null);
            FIRST_BLOCKING_INTERRUPT_EXIT.set(null);
        }

        private static boolean observedInterruption() {
            return INTERRUPTED.get();
        }

        private static boolean enteredCall(long taskId) {
            return TASKS_THAT_ENTERED_CALL.contains(taskId);
        }

        @Override
        public ProgressState call() {
            TASKS_THAT_ENTERED_CALL.add(taskId);
            CALL_COUNT.incrementAndGet();
            if (!threadsShare && taskId == firstBlockingTaskIdForGate) {
                CountDownLatch enteredCall = FIRST_BLOCKING_CALL_ENTERED.get();
                if (enteredCall != null) {
                    enteredCall.countDown();
                }
            }
            if (STOP.get()) {
                return ProgressState.DONE;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                INTERRUPTED.set(true);
                Thread.currentThread().interrupt();
                if (!threadsShare && taskId == firstBlockingTaskIdForGate) {
                    CountDownLatch interruptedExit = FIRST_BLOCKING_INTERRUPT_EXIT.get();
                    if (interruptedExit != null) {
                        interruptedExit.countDown();
                    }
                }
                return ProgressState.DONE;
            }
            return ProgressState.MADE_PROGRESS;
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public boolean isThreadsShare() {
            return threadsShare;
        }
    }
}
