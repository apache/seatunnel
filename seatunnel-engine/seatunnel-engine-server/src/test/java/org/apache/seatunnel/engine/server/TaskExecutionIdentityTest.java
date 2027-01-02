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

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.core.classloader.DefaultClassLoaderService;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.WorkerJobTable;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarOutputStream;

import static org.apache.seatunnel.engine.server.execution.ExecutionState.CANCELED;
import static org.apache.seatunnel.engine.server.execution.ExecutionState.FINISHED;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises deployment identity across real task deserialization, publication and completion. */
class TaskExecutionIdentityTest extends AbstractSeaTunnelServerTest<TaskExecutionIdentityTest> {

    private static final long TIMEOUT_SECONDS = 10;
    private static final long TASK_ID = 1L;
    private static final ConcurrentMap<Long, Gates> GATES = new ConcurrentHashMap<>();

    private FlakeIdGenerator ids;
    private Set<URL> jars;

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig config = super.loadSeaTunnelConfig();
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(1);
        config.getEngineConfig().setClassloaderCacheMode(false);
        return config;
    }

    @Override
    @BeforeAll
    public void before() {
        super.before();
        ids = instance.getFlakeIdGenerator("execution-identity");
        server.getTaskExecutionService()
                .getSeaTunnelConfig()
                .getEngineConfig()
                .setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
    }

    @BeforeEach
    void createClasspath(@TempDir Path directory) throws IOException {
        Path jar = directory.resolve("connector.jar");
        try (JarOutputStream ignored = new JarOutputStream(Files.newOutputStream(jar))) {
            jars = Collections.singleton(jar.toUri().toURL());
        }
    }

    @AfterEach
    void releaseTasks() {
        GATES.values()
                .forEach(
                        gates -> {
                            gates.publish.countDown();
                            gates.finish.countDown();
                        });
        GATES.clear();
    }

    @Test
    void replayAndDelayedCommandsCannotReplaceAnExecution() throws Exception {
        TaskExecutionService tasks = server.getTaskExecutionService();
        SlotService slots = server.getSlotService();
        long jobId = ids.newId();
        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupImmutableInformation first = deployment(location);
        TaskGroupImmutableInformation next = deployment(location);
        Long originalId = first.getExecutionId();
        Long nextId = next.getExecutionId();
        Gates original = GATES.get(originalId);
        Gates replacement = GATES.get(nextId);

        SlotProfile grant = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        try {
            SlotContext slot = slots.getSlotContext(grant);
            assertTrue(slot.deployTask(first).isSuccess());
            assertTrue(original.running.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            TaskGroupContext active = tasks.getActiveExecutionContext(location);
            assertEquals(originalId, tasks.resolveExecutionId(location, slot));
            assertTrue(slot.deployTask(first).isSuccess());
            assertEquals(TaskDeployState.Status.FAILED, slot.deployTask(next).getStatus());
            assertSame(active, tasks.getActiveExecutionContext(location));
            assertEquals(1, original.preparations.get());
            assertEquals(1, original.initializations.get());
            assertEquals(0, replacement.preparations.get());
            assertThrows(
                    IllegalStateException.class,
                    () -> tasks.notifyCleanTaskGroupContext(location, originalId));
            assertTrue(tasks.cancelTaskGroup(location, originalId));
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> tasks.isTaskGroupEnded(location));
            tasks.notifyCleanTaskGroupContext(location, originalId);

            // A delayed retry can still reach this allocation after checkpoint cleanup.
            Data replay = nodeEngine.getSerializationService().toData(first);
            assertTrue(slot.deployTask(replay).isSuccess());
            assertEquals(1, original.preparations.get());
            assertEquals(1, original.initializations.get());
            assertEquals(1, original.calls.get());
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> tasks.getExecutionContext(location));
        } finally {
            slots.releaseSlot(jobId, grant);
        }

        SlotProfile newGrant = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        try {
            assertEquals(grant.getSlotID(), newGrant.getSlotID());
            assertThrows(WrongTargetSlotException.class, () -> slots.getSlotContext(grant));
            SlotContext slot = slots.getSlotContext(newGrant);
            assertTrue(slot.deployTask(next).isSuccess());
            assertTrue(replacement.running.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            TaskGroupContext active = tasks.getActiveExecutionContext(location);
            assertEquals(nextId, tasks.resolveExecutionId(location, slot));
            assertFalse(tasks.isTaskGroupExecuting(location, originalId));
            assertFalse(tasks.cancelTaskGroup(location, originalId));
            tasks.notifyCleanTaskGroupContext(location, originalId);
            assertTrue(tasks.isTaskGroupExecuting(location, nextId));
            assertSame(active, tasks.getActiveExecutionContext(location));

            replacement.finish.countDown();
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> tasks.isTaskGroupEnded(location));
            tasks.notifyCleanTaskGroupContext(location, originalId);
            assertSame(active, tasks.getExecutionContext(location));
            tasks.notifyCleanTaskGroupContext(location, nextId);
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> tasks.getExecutionContext(location));
        } finally {
            slots.releaseSlot(jobId, newGrant);
        }
        await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .until(() -> !tasks.getJobTable().containsJob(jobId));
    }

    @Test
    void cancellationBeforeDeploymentRejectsTheLateCommandOnTheOriginalSlot() {
        TaskExecutionService tasks = server.getTaskExecutionService();
        SlotService slots = server.getSlotService();
        long jobId = ids.newId();
        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupImmutableInformation info = deployment(location);
        Long executionId = info.getExecutionId();
        SlotProfile grant = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        try {
            SlotContext slot = slots.getSlotContext(grant);
            // No execution can send a terminal report when cancellation arrives first.
            assertFalse(tasks.cancelTaskGroup(location, executionId, slot));
            assertEquals(TaskDeployState.Status.FAILED, slot.deployTask(info).getStatus());
            assertEquals(0, GATES.get(executionId).preparations.get());
            assertFalse(tasks.isTaskGroupExecuting(location, executionId));
            assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> tasks.getExecutionContext(location));
        } finally {
            slots.releaseSlot(jobId, grant);
        }
        assertFalse(tasks.getJobTable().containsJob(jobId));
    }

    @Test
    void cancellationDuringPreparationReportsCanceledWithoutStartingTheTask() throws Exception {
        TaskGroupLocation location = new TaskGroupLocation(ids.newId(), 1, 1);
        TaskGroupImmutableInformation info = deployment(location);
        Long executionId = info.getExecutionId();
        Gates gates = GATES.get(executionId);
        gates.publish = new CountDownLatch(1);
        DefaultClassLoaderService loaders =
                new DefaultClassLoaderService(false, server.getNodeEngine());
        ExecutorService deployer = Executors.newSingleThreadExecutor();
        try (ReportingWorker worker = new ReportingWorker(server, loaders)) {
            Future<TaskDeployState> deployment = deployer.submit(() -> worker.deployTask(info));
            assertTrue(gates.preparing.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue(worker.getJobTable().containsJob(location.getJobId()));
            assertEquals(1, loaders.queryClassLoaderReferenceCount(location.getJobId(), jars));
            assertThrows(
                    IllegalStateException.class,
                    () -> worker.notifyCleanTaskGroupContext(location, executionId));
            assertTrue(worker.cancelTaskGroup(location, executionId));
            gates.publish.countDown();
            deployment.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            worker.assertReport(info, CANCELED);
            assertFalse(worker.isTaskGroupExecuting(location, executionId));
            assertEquals(0, gates.initializations.get());
            assertEquals(0, gates.calls.get());
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> !worker.getJobTable().containsJob(location.getJobId()));
            assertEquals(0, loaders.queryClassLoaderCount());
        } finally {
            gates.publish.countDown();
            deployer.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void releasingOneJobPreservesTheOtherJobsClassLoader(boolean cacheMode) throws Exception {
        DefaultClassLoaderService loaders =
                new DefaultClassLoaderService(cacheMode, server.getNodeEngine());
        TaskGroupLocation first = new TaskGroupLocation(ids.newId(), 1, 1);
        TaskGroupLocation second = new TaskGroupLocation(ids.newId(), 1, 1);
        TaskGroupImmutableInformation firstDeployment = deployment(first);
        TaskGroupImmutableInformation secondDeployment = deployment(second);
        try (ReportingWorker worker = new ReportingWorker(server, loaders)) {
            WorkerJobTable jobs = worker.getJobTable();
            assertTrue(worker.deployTask(firstDeployment).isSuccess());
            assertTrue(worker.deployTask(secondDeployment).isSuccess());
            assertTrue(
                    GATES.get(firstDeployment.getExecutionId())
                            .running
                            .await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue(
                    GATES.get(secondDeployment.getExecutionId())
                            .running
                            .await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            ClassLoader firstLoader =
                    worker.getActiveExecutionContext(first).getClassLoader(TASK_ID);
            ClassLoader secondLoader =
                    worker.getActiveExecutionContext(second).getClassLoader(TASK_ID);
            assertNotNull(firstLoader);
            assertNotNull(secondLoader);
            int references = loaders.queryClassLoaderReferenceCount(second.getJobId(), jars);
            if (cacheMode) {
                assertSame(firstLoader, secondLoader);
                assertEquals(2, references);
            } else {
                assertNotSame(firstLoader, secondLoader);
                assertEquals(1, references);
            }

            GATES.get(firstDeployment.getExecutionId()).finish.countDown();
            worker.assertReport(firstDeployment, FINISHED);
            worker.notifyCleanTaskGroupContext(first, firstDeployment.getExecutionId());
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> !jobs.containsJob(first.getJobId()));
            assertTrue(jobs.containsJob(second.getJobId()));
            assertEquals(1, loaders.queryClassLoaderReferenceCount(second.getJobId(), jars));
            assertSame(
                    secondLoader, worker.getActiveExecutionContext(second).getClassLoader(TASK_ID));
            assertTrue(worker.cancelTaskGroup(second, secondDeployment.getExecutionId()));
            worker.assertReport(secondDeployment, CANCELED);
            worker.notifyCleanTaskGroupContext(second, secondDeployment.getExecutionId());
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> !jobs.containsJob(second.getJobId()));
            assertEquals(0, loaders.queryClassLoaderReferenceCount(second.getJobId(), jars));
            assertEquals(
                    cacheMode, loaders.queryClassLoaderById(second.getJobId(), jars).isPresent());
        }
    }

    private TaskGroupImmutableInformation deployment(TaskGroupLocation location) {
        long id = ids.newId();
        GATES.put(id, new Gates());
        return new TaskGroupImmutableInformation(
                location.getJobId(),
                id,
                TaskGroupType.DEFAULT,
                location,
                "identity-" + id,
                Collections.singletonList(
                        nodeEngine.getSerializationService().toData(new GatedTask(id))),
                Collections.singletonList(jars),
                Collections.singletonList(Collections.emptySet()));
    }

    /**
     * Record the report at the worker boundary without registering synthetic jobs on the master.
     */
    private static final class ReportingWorker extends TaskExecutionService
            implements AutoCloseable {
        private final BlockingQueue<TaskExecutionState> reports = new LinkedBlockingQueue<>();

        private ReportingWorker(SeaTunnelServer server, DefaultClassLoaderService loaders) {
            super(
                    loaders,
                    server.getNodeEngine(),
                    server.getEngineContext(),
                    server.getEventService());
            getSeaTunnelConfig()
                    .getEngineConfig()
                    .setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        }

        @Override
        void notifyTaskStatusToMaster(TaskGroupLocation location, TaskExecutionState state) {
            reports.add(state);
        }

        private void assertReport(TaskGroupImmutableInformation info, ExecutionState expected)
                throws InterruptedException {
            TaskExecutionState state = reports.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertNotNull(state);
            assertEquals(info.getExecutionId(), state.getExecutionId());
            assertEquals(info.getTaskGroupLocation(), state.getTaskGroupLocation());
            assertEquals(expected, state.getExecutionState());
        }

        @Override
        public void close() {
            shutdown();
            getClassLoaderService().close();
        }
    }

    /** The worker runs a deserialized task, so the gates are shared by execution ID. */
    private static final class Gates {
        private final CountDownLatch preparing = new CountDownLatch(1);
        private CountDownLatch publish = new CountDownLatch(0);
        private final CountDownLatch running = new CountDownLatch(1);
        private final CountDownLatch finish = new CountDownLatch(1);
        private final AtomicInteger preparations = new AtomicInteger();
        private final AtomicInteger initializations = new AtomicInteger();
        private final AtomicInteger calls = new AtomicInteger();
    }

    private static final class GatedTask implements Task {
        private final long executionId;
        private transient Gates gates;

        private GatedTask(long executionId) {
            this.executionId = executionId;
        }

        @Override
        public Long getTaskID() {
            return TASK_ID;
        }

        @Override
        public void setTaskExecutionContext(TaskExecutionContext context) {
            gates = GATES.get(executionId);
            gates.preparations.incrementAndGet();
            gates.preparing.countDown();
            try {
                if (!gates.publish.await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Preparation not released for " + executionId);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
        }

        @Override
        public void init() {
            gates.initializations.incrementAndGet();
        }

        @Override
        public ProgressState call() throws InterruptedException {
            gates.calls.incrementAndGet();
            gates.running.countDown();
            if (!gates.finish.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Task not released for " + executionId);
            }
            return ProgressState.DONE;
        }

        @Override
        public void cancel() {
            gates.finish.countDown();
        }
    }
}
