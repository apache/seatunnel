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

package org.apache.seatunnel.engine.server.process.child;

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.exception.JobProcessBusyException;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionLease;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.TaskServices;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;
import org.apache.seatunnel.engine.server.process.ipc.TaskIpc;
import org.apache.seatunnel.engine.server.task.AbstractTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Child runtime, restore admission and nested task callbacks over real channels. */
class JobProcessRunnerTest extends AbstractSeaTunnelServerTest {
    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig config = super.loadSeaTunnelConfig();
        // Long backup interval ensures batch jobs finish well before any periodic report tick.
        config.getEngineConfig().setJobMetricsBackupInterval(60);
        return config;
    }

    /**
     * Reject the original metrics payload before the transport can enqueue it. The sender must
     * preserve the original execution, distinguish an encoding error from oversized metrics, and
     * keep the channel usable by its siblings.
     */
    @Test
    @Timeout(30)
    void unencodableSampleHandsOffOnlyTheFailureOfItsOriginalExecution() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) nodeEngine.getSerializationService();
        TaskGroupLocation group = new TaskGroupLocation(75005L, 1, 1L);
        TaskLocation task = new TaskLocation(group, 1L, 0);
        TaskExecutionState terminal = new TaskExecutionState(group, ExecutionState.FINISHED, 9L);
        AtomicInteger received = new AtomicInteger();
        try (PipedInputStream toWorker = new PipedInputStream(65536);
                PipedOutputStream upload = new PipedOutputStream(toWorker);
                PipedInputStream toChild = new PipedInputStream(65536);
                PipedOutputStream download = new PipedOutputStream(toChild);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, toWorker, download, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, toChild, upload, e -> {})) {
            worker.start(
                    (command, input) -> {
                        if (JobProcessChannel.TERMINAL.equals(command)) {
                            TaskExecutionState delivered = input.readObject();
                            assertEquals(group, delivered.getTaskGroupLocation());
                            assertEquals(9L, delivered.getExecutionId());
                            assertEquals(ExecutionState.FINISHED, delivered.getExecutionState());
                            assertNull(input.readObject());
                            assertEquals(
                                    "Cannot encode terminal before IPC dispatch",
                                    input.<String>readObject());
                            received.incrementAndGet();
                        }
                        return command;
                    });
            child.start((command, input) -> null);
            JobProcessRunner runner =
                    Mockito.mock(JobProcessRunner.class, Mockito.CALLS_REAL_METHODS);
            ReflectionUtils.setField(runner, "commands", new TaskIpc(child));
            runner.reportMetricsSnapshot(
                    Map.of(task, new UnencodableMetrics()),
                    Map.of(task, "sink"),
                    Map.of(group, 9L),
                    terminal);
            assertEquals(1, received.get());
            assertEquals("lease", child.request("lease").get(5, TimeUnit.SECONDS));
        }
    }

    /** Deliberately fail Java serialization without manufacturing an IPC exception. */
    private static final class UnencodableMetrics extends SeaTunnelMetricsContext {
        private void writeObject(ObjectOutputStream out) throws IOException {
            throw new IOException("Connector details must stay local");
        }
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
                            TaskExecutionState state = data.readObject();
                            assertEquals(group, state.getTaskGroupLocation());
                            assertTrue(data.<Boolean>readObject());
                            Map<TaskLocation, SeaTunnelMetricsContext> sample = data.readObject();
                            Map<TaskLocation, String> names = data.readObject();
                            assertEquals("sink", names.get(task));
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
            var commands = new TaskIpc(child);
            blocked.add(commands.request("report"));
            for (int i = 1; i < 32; i++) {
                blocked.add(commands.request(i < 4 ? "event" : "invoke"));
            }
            try {
                assertTrue(busy.await(5, TimeUnit.SECONDS));
                JobProcessRunner runner =
                        Mockito.mock(JobProcessRunner.class, Mockito.CALLS_REAL_METHODS);
                ReflectionUtils.setField(runner, "channel", child);
                ReflectionUtils.setField(runner, "commands", commands);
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
            var childCommands = new TaskIpc(child);
            var workerCommands = new TaskIpc(worker);
            task.setTaskExecutionContext(
                    new ChildTaskContext(
                            task, tasks, childCommands, TaskExecutionLease.UNRESTRICTED));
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
                            return workerCommands
                                    .invoke(data.readObject(), data.readObject())
                                    .join();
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
                                            childCommands.sendToMember(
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

            var commands = new TaskIpc(child);
            TaskExecutionService childService = Mockito.mock(TaskExecutionService.class);

            SourceSplitEnumeratorTask<?> enumerator =
                    new SourceSplitEnumeratorTask<>(
                            75001L,
                            new TaskLocation(new TaskGroupLocation(75001L, 1, 1L), 1L, 0),
                            null);
            enumerator.setTaskExecutionContext(
                    new ChildTaskContext(
                            enumerator, childService, commands, TaskExecutionLease.UNRESTRICTED));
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
                    new ChildTaskContext(
                            sibling, childService, commands, TaskExecutionLease.UNRESTRICTED));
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
                commands.request("event").join();
                commands.request("report").join();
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

            var commands = new TaskIpc(child);
            TaskExecutionService childService = Mockito.mock(TaskExecutionService.class);

            SourceSplitEnumeratorTask<?> enumerator =
                    new SourceSplitEnumeratorTask<>(
                            75002L,
                            new TaskLocation(new TaskGroupLocation(75002L, 1, 1L), 1L, 0),
                            null);
            enumerator.setTaskExecutionContext(
                    new ChildTaskContext(
                            enumerator, childService, commands, TaskExecutionLease.UNRESTRICTED));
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
}
