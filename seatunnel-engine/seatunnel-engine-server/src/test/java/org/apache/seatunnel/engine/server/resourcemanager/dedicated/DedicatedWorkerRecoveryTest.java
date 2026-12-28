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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DedicatedWorkerRecoveryTest {

    private static final long INITIAL_BACKOFF = 5;
    private static final long MAX_BACKOFF = 20;
    private static final long STARTUP_WINDOW = 60000;

    @Test
    void replacesATerminatedWorkerAndReturnsToTheExpectedCount() {
        AtomicInteger launches = new AtomicInteger();
        DedicatedWorkerRecovery<ResourceID> recovery =
                recovery(
                        2,
                        () -> {
                            launches.incrementAndGet();
                            return completed();
                        });
        recovery.start(2);

        recovery.workerTerminated(initialWorker(), "exit");

        await(() -> launches.get() == 1 && recovery.liveWorkerCount() == 2);
        assertEquals(0, recovery.pendingWorkerCount());
        recovery.close();
    }

    @Test
    void retriesAFailedReplacementAndRecovers() {
        AtomicInteger launches = new AtomicInteger();
        DedicatedWorkerRecovery<ResourceID> recovery =
                recovery(
                        1,
                        () -> {
                            int attempt = launches.incrementAndGet();
                            return attempt < 3 ? failed("launch rejected") : completed();
                        });
        recovery.start(1);

        recovery.workerTerminated(initialWorker(), "exit");

        await(() -> recovery.liveWorkerCount() == 1);
        assertEquals(3, launches.get());
        recovery.close();
    }

    @Test
    void tripsTheCircuitBreakerAfterConsecutiveFailures() {
        AtomicInteger launches = new AtomicInteger();
        AtomicReference<Throwable> breaker = new AtomicReference<>();
        DedicatedWorkerRecovery<ResourceID> recovery =
                new DedicatedWorkerRecovery<>(
                        "Dedicated job 7",
                        1,
                        () -> {
                            launches.incrementAndGet();
                            return failed("worker exits immediately");
                        },
                        INITIAL_BACKOFF,
                        MAX_BACKOFF,
                        STARTUP_WINDOW,
                        3,
                        breaker::set);
        recovery.start(1);

        recovery.workerTerminated(initialWorker(), "exit");

        await(() -> breaker.get() != null);
        assertEquals(3, launches.get());
        assertTrue(breaker.get().getMessage().contains("after 3 consecutive attempts"));
        assertNotNull(breaker.get().getCause());
        assertEquals(0, recovery.liveWorkerCount());
        assertEquals(0, recovery.pendingWorkerCount());

        recovery.workerTerminated(initialWorker(), "exit");
        sleep(50);
        assertEquals(3, launches.get(), "The breaker must stop further replacements");
        recovery.close();
    }

    @Test
    void wakesPendingSlotRequestsWhenAReplacementIsLive() {
        AtomicInteger wakeUps = new AtomicInteger();
        DedicatedWorkerRecovery<ResourceID> recovery =
                new DedicatedWorkerRecovery<>(
                        "Dedicated job 7",
                        1,
                        DedicatedWorkerRecoveryTest::completed,
                        INITIAL_BACKOFF,
                        MAX_BACKOFF,
                        STARTUP_WINDOW,
                        3,
                        error -> {},
                        wakeUps::incrementAndGet);
        recovery.start(1);

        recovery.workerTerminated(initialWorker(), "exit");

        await(() -> wakeUps.get() == 1);
        assertEquals(1, recovery.liveWorkerCount());
        recovery.close();
    }

    @Test
    void keepsOneReplacementPerTerminatedWorker() {
        List<CompletableFuture<ResourceID>> launches = new CopyOnWriteArrayList<>();
        DedicatedWorkerRecovery<ResourceID> recovery =
                recovery(
                        2,
                        () -> {
                            CompletableFuture<ResourceID> pending = new CompletableFuture<>();
                            launches.add(pending);
                            return pending;
                        });
        recovery.start(2);

        recovery.workerTerminated(initialWorker(), "exit");
        recovery.workerTerminated(initialWorker(), "exit");

        await(() -> launches.size() == 2);
        assertEquals(0, recovery.liveWorkerCount());
        for (CompletableFuture<ResourceID> launch : launches) {
            launch.complete(new ResourceID("replacement"));
        }
        await(() -> recovery.liveWorkerCount() == 2);
        assertEquals(0, recovery.pendingWorkerCount());
        recovery.close();
    }

    @Test
    void closeStopsSchedulingAndDiscardsInFlightResults() {
        AtomicInteger launches = new AtomicInteger();
        CompletableFuture<ResourceID> inFlight = new CompletableFuture<>();
        DedicatedWorkerRecovery<ResourceID> recovery =
                new DedicatedWorkerRecovery<>(
                        "Dedicated job 7",
                        1,
                        () -> {
                            launches.incrementAndGet();
                            return inFlight;
                        },
                        INITIAL_BACKOFF,
                        MAX_BACKOFF,
                        STARTUP_WINDOW,
                        3,
                        error -> {});
        recovery.start(1);

        recovery.workerTerminated(initialWorker(), "exit");
        await(() -> launches.get() == 1);

        recovery.close();
        recovery.workerTerminated(initialWorker(), "exit");
        inFlight.complete(new ResourceID("late-worker"));

        sleep(50);
        assertEquals(1, launches.get(), "A closed loop must not schedule another replacement");
        assertEquals(0, recovery.liveWorkerCount(), "A result arriving after close is discarded");
    }

    @Test
    void tripsWhenReplacementsKeepExitingDuringStartup() {
        List<ResourceID> launched = new CopyOnWriteArrayList<>();
        AtomicInteger counter = new AtomicInteger();
        AtomicReference<Throwable> breaker = new AtomicReference<>();
        DedicatedWorkerRecovery<ResourceID> recovery =
                new DedicatedWorkerRecovery<>(
                        "Dedicated job 7",
                        1,
                        () -> {
                            ResourceID worker =
                                    new ResourceID("replacement-" + counter.incrementAndGet());
                            launched.add(worker);
                            return CompletableFuture.completedFuture(worker);
                        },
                        INITIAL_BACKOFF,
                        MAX_BACKOFF,
                        STARTUP_WINDOW,
                        3,
                        breaker::set);
        recovery.start(1);

        recovery.workerTerminated(initialWorker(), "exit");
        for (int index = 0; index < 3; index++) {
            int expectedLaunches = index + 1;
            await(() -> launched.size() >= expectedLaunches && recovery.liveWorkerCount() == 1);
            recovery.workerTerminated(launched.get(index), "exit immediately");
        }

        await(() -> breaker.get() != null);
        assertEquals(3, launched.size());
        assertTrue(breaker.get().getMessage().contains("kept exiting during startup"));
        assertEquals(0, recovery.liveWorkerCount());
        recovery.close();
    }

    @Test
    void validatesItsConfiguration() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new DedicatedWorkerRecovery<ResourceID>(
                                "Job",
                                0,
                                DedicatedWorkerRecoveryTest::completed,
                                1,
                                1,
                                STARTUP_WINDOW,
                                1,
                                e -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new DedicatedWorkerRecovery<ResourceID>(
                                "Job",
                                1,
                                DedicatedWorkerRecoveryTest::completed,
                                10,
                                5,
                                STARTUP_WINDOW,
                                1,
                                e -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new DedicatedWorkerRecovery<ResourceID>(
                                "Job",
                                1,
                                DedicatedWorkerRecoveryTest::completed,
                                1,
                                1,
                                STARTUP_WINDOW,
                                0,
                                e -> {}));

        DedicatedWorkerRecovery<ResourceID> recovery =
                new DedicatedWorkerRecovery<>(
                        "Job",
                        1,
                        DedicatedWorkerRecoveryTest::completed,
                        1,
                        1,
                        STARTUP_WINDOW,
                        1,
                        e -> {});
        assertThrows(IllegalArgumentException.class, () -> recovery.start(2));
        recovery.start(1);
        assertThrows(IllegalStateException.class, () -> recovery.start(1));
        recovery.close();
        assertThrows(IllegalStateException.class, () -> recovery.start(1));
    }

    private static DedicatedWorkerRecovery<ResourceID> recovery(
            int expectedWorkers, Supplier<CompletableFuture<ResourceID>> launch) {
        return new DedicatedWorkerRecovery<>(
                "Dedicated job 7",
                expectedWorkers,
                launch,
                INITIAL_BACKOFF,
                MAX_BACKOFF,
                STARTUP_WINDOW,
                3,
                error -> {});
    }

    private static ResourceID initialWorker() {
        return new ResourceID("initial-worker");
    }

    private static CompletableFuture<ResourceID> completed() {
        return CompletableFuture.completedFuture(new ResourceID("worker"));
    }

    private static CompletableFuture<ResourceID> failed(String message) {
        CompletableFuture<ResourceID> future = new CompletableFuture<>();
        future.completeExceptionally(new IllegalStateException(message));
        return future;
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            sleep(5);
        }
        assertTrue(condition.getAsBoolean(), "Condition not reached before the deadline");
    }

    private static void sleep(long millis) {
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
