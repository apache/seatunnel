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

package org.apache.seatunnel.engine.server.task.source;

import org.apache.seatunnel.api.source.scheduler.AsyncFailurePolicy;
import org.apache.seatunnel.api.source.scheduler.AsyncTaskKey;
import org.apache.seatunnel.api.source.scheduler.AsyncTaskOptions;
import org.apache.seatunnel.engine.server.TaskExecutionService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class ManagedCoordinatorSchedulerTest {

    /**
     * Drive the timeout from inside the callable so the coordinator observes cancellation while
     * connector code is still running. A late invocation after a queued timeout must be fenced.
     */
    @Test
    void timeoutKeepsWorkerSlotUntilExitAndFencesLateStarts() throws Exception {
        TaskExecutionService service = Mockito.mock(TaskExecutionService.class);
        List<Callable<?>> workers = new ArrayList<>();
        List<Runnable> timers = new ArrayList<>();
        Mockito.doAnswer(
                        call -> {
                            workers.add(call.getArgument(1));
                            return Mockito.mock(Future.class);
                        })
                .when(service)
                .submitManagedSourceAsync(Mockito.any(), Mockito.any(Callable.class));
        Mockito.doAnswer(
                        call -> {
                            timers.add(call.getArgument(0));
                            return Mockito.mock(ScheduledFuture.class);
                        })
                .when(service)
                .scheduleManagedSourceCoordinatorTimer(Mockito.any(), Mockito.anyLong());
        AtomicReference<Throwable> error = new AtomicReference<>();
        ManagedCoordinatorScheduler scheduler =
                new ManagedCoordinatorScheduler(
                        service,
                        "epoch",
                        getClass().getClassLoader(),
                        1,
                        4,
                        1,
                        error::set,
                        ignored -> {});
        AtomicInteger callbacks = new AtomicInteger();
        AtomicInteger lateRuns = new AtomicInteger();
        AsyncTaskOptions options =
                AsyncTaskOptions.builder()
                        .failurePolicy(AsyncFailurePolicy.HANDLE_IN_COORDINATOR)
                        .build();
        List<Throwable> failures = new ArrayList<>();
        List<Integer> startsWhileRunning = new ArrayList<>();
        scheduler.callAsync(
                AsyncTaskKey.of("first"),
                () -> {
                    timers.get(0).run();
                    scheduler.drainOneCallback();
                    startsWhileRunning.add(workers.size());
                    return "late";
                },
                (result, failure) -> {
                    callbacks.incrementAndGet();
                    failures.add(failure);
                },
                options);
        scheduler.callAsync(
                AsyncTaskKey.of("second"),
                lateRuns::incrementAndGet,
                (result, failure) -> failures.add(failure),
                options);
        workers.get(0).call();
        Assertions.assertEquals(1, callbacks.get());
        Assertions.assertEquals(1, startsWhileRunning.get(0).intValue());
        Assertions.assertEquals(1, scheduler.runningCount());
        Assertions.assertTrue(scheduler.drainOneCallback());
        Assertions.assertEquals(2, workers.size());
        timers.get(1).run();
        Assertions.assertTrue(scheduler.drainOneCallback());
        workers.get(1).call();
        Assertions.assertEquals(0, lateRuns.get());
        Assertions.assertEquals(2, failures.size());
        Assertions.assertTrue(failures.stream().allMatch(TimeoutException.class::isInstance));
        Assertions.assertEquals(0, scheduler.runningCount());
        Assertions.assertFalse(scheduler.hasPendingCallbacks());
        Assertions.assertNull(error.get());
        scheduler.close();
    }

    @Test
    void shouldReplacePendingTimerWithSameKey() {
        TaskExecutionService executionService = Mockito.mock(TaskExecutionService.class);
        List<Runnable> timerCallbacks = new ArrayList<>();
        List<ScheduledFuture<?>> timerFutures = new ArrayList<>();
        Mockito.when(
                        executionService.scheduleManagedSourceCoordinatorTimer(
                                Mockito.any(Runnable.class), Mockito.anyLong()))
                .thenAnswer(
                        invocation -> {
                            timerCallbacks.add(invocation.getArgument(0));
                            ScheduledFuture<?> future = Mockito.mock(ScheduledFuture.class);
                            timerFutures.add(future);
                            return future;
                        });
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicInteger wakeups = new AtomicInteger();
        ManagedCoordinatorScheduler scheduler =
                new ManagedCoordinatorScheduler(
                        executionService,
                        "epoch",
                        getClass().getClassLoader(),
                        2,
                        16,
                        4,
                        failure::set,
                        ignored -> wakeups.incrementAndGet());
        AtomicInteger executions = new AtomicInteger();
        AsyncTaskKey key = AsyncTaskKey.of("discovery-tick");

        scheduler.scheduleInCoordinatorThread(
                key, Duration.ofSeconds(1), () -> executions.addAndGet(1));
        scheduler.scheduleInCoordinatorThread(
                key, Duration.ofSeconds(1), () -> executions.addAndGet(10));

        Mockito.verify(timerFutures.get(0)).cancel(false);
        timerCallbacks.get(0).run();
        timerCallbacks.get(1).run();
        Assertions.assertEquals(2, wakeups.get());
        Assertions.assertTrue(scheduler.drainOneCallback());
        Assertions.assertTrue(scheduler.drainOneCallback());
        Assertions.assertEquals(10, executions.get());
        Assertions.assertNull(failure.get());

        scheduler.close();
    }

    @Test
    void shouldReconcileCancellationWithoutUsingCallbackCapacity() {
        TaskExecutionService executionService = Mockito.mock(TaskExecutionService.class);
        Future<?> workerFuture = Mockito.mock(Future.class);
        Mockito.doReturn(workerFuture)
                .when(executionService)
                .submitManagedSourceAsync(
                        Mockito.any(), Mockito.any(java.util.concurrent.Callable.class));
        Mockito.when(
                        executionService.scheduleManagedSourceCoordinatorTimer(
                                Mockito.any(Runnable.class), Mockito.anyLong()))
                .thenReturn(Mockito.mock(ScheduledFuture.class));
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ManagedCoordinatorScheduler scheduler =
                new ManagedCoordinatorScheduler(
                        executionService,
                        "epoch",
                        getClass().getClassLoader(),
                        1,
                        2,
                        1,
                        failure::set,
                        ignored -> {});

        scheduler
                .callAsync(
                        AsyncTaskKey.of("cancelled"),
                        () -> "unused",
                        (result, error) -> Assertions.fail("Cancelled callback must not run"),
                        org.apache.seatunnel.api.source.scheduler.AsyncTaskOptions.defaults())
                .cancel();

        Assertions.assertEquals(1, scheduler.runningCount());
        Assertions.assertTrue(scheduler.hasPendingCallbacks());
        Assertions.assertTrue(scheduler.drainOneCallback());
        Assertions.assertEquals(0, scheduler.runningCount());
        Assertions.assertFalse(scheduler.hasPendingCallbacks());
        Assertions.assertNull(failure.get());

        scheduler.close();
    }
}
