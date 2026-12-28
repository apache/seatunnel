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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerGroupTest {

    private static final WorkerSpecification SPECIFICATION = new WorkerSpecification(2048, 1, 2);
    private static final Supplier<String> MASTER = () -> "127.0.0.1:5801";

    @Test
    void startsExpectedWorkersAndWaitsForRegistration() throws Exception {
        FakeDriver driver = new FakeDriver();
        WorkerGroup<ResourceID> group =
                new WorkerGroup<>(
                        "Application",
                        driver,
                        2,
                        SPECIFICATION,
                        5000,
                        MASTER,
                        driver::launchedCount);
        try {
            group.start();
            group.awaitWorkerRegistration();

            assertEquals(2, driver.requests.get());
            assertSame(SPECIFICATION, driver.lastSpecification);
            assertTrue(driver.events != null, "Driver must receive the resource event handler");
        } finally {
            group.close("test finished");
        }
        assertEquals(2, driver.releases.get());
        assertTrue(driver.closed);
    }

    @Test
    void launchesOnlyTheMissingWorkersOfARecoveredJob() throws Exception {
        FakeDriver driver = new FakeDriver();
        int alreadyStarted = 2;
        WorkerGroup<ResourceID> group =
                new WorkerGroup<>(
                        "Job",
                        driver,
                        3,
                        SPECIFICATION,
                        5000,
                        MASTER,
                        () -> alreadyStarted + driver.launchedCount(),
                        driver::requestWorker,
                        null,
                        alreadyStarted);
        try {
            group.start();
            group.awaitWorkerRegistration();

            assertEquals(1, driver.requests.get());
            assertEquals(1, driver.launchedCount());
        } finally {
            group.close("test finished");
        }
        // Adopted workers are owned by the driver, so stopWorkers reclaims them; this group only
        // releases the worker it launched.
        assertEquals(1, driver.releases.get());
    }

    @Test
    void rejectsAnAlreadyStartedCountAboveTheExpectedWorkers() {
        FakeDriver driver = new FakeDriver();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new WorkerGroup<>(
                                "Job",
                                driver,
                                2,
                                SPECIFICATION,
                                5000,
                                MASTER,
                                driver::launchedCount,
                                driver::requestWorker,
                                null,
                                3));
    }

    @Test
    void reportsDriverFailureThroughTheSharedFailureFuture() throws Exception {
        FakeDriver driver = new FakeDriver();
        IllegalStateException cause = new IllegalStateException("driver failed");
        driver.initializeFailure = cause;
        WorkerGroup<ResourceID> group =
                new WorkerGroup<>(
                        "Application",
                        driver,
                        1,
                        SPECIFICATION,
                        5000,
                        MASTER,
                        driver::launchedCount);
        try {
            group.start();

            assertThrows(Exception.class, group::awaitWorkerRegistration);
            Throwable reported =
                    assertThrows(ExecutionException.class, () -> group.getFailureFuture().get())
                            .getCause();
            assertSame(cause, reported);
            assertEquals(0, driver.requests.get());
        } finally {
            group.close("test finished");
        }
    }

    @Test
    void stopIsIdempotentAndReleasesEachWorkerOnce() throws Exception {
        FakeDriver driver = new FakeDriver();
        WorkerGroup<ResourceID> group =
                new WorkerGroup<>(
                        "Application",
                        driver,
                        2,
                        SPECIFICATION,
                        5000,
                        MASTER,
                        driver::launchedCount);
        group.start();
        group.awaitWorkerRegistration();

        group.stop();
        group.stop();

        assertEquals(2, driver.releases.get());
    }

    @Test
    void closeCancelsPendingAllocationsAndPublishesAbortedResult() throws Exception {
        FakeDriver driver = new FakeDriver();
        driver.completeRequests = false;
        WorkerGroup<ResourceID> group =
                new WorkerGroup<>(
                        "Application",
                        driver,
                        1,
                        SPECIFICATION,
                        5000,
                        MASTER,
                        driver::launchedCount);
        group.start();
        awaitRequests(driver, 1);

        group.close("aborted before start");

        assertTrue(driver.pending.get(0).isCancelled());
        assertEquals(ApplicationStatus.FAILED, driver.finalStatus);
        assertEquals("aborted before start", driver.diagnostics);
        assertTrue(driver.closed);
    }

    @Test
    void unexpectedWorkerExitNamesTheOwnerAndWorker() throws Exception {
        FakeDriver driver = new FakeDriver();
        WorkerGroup<ResourceID> group =
                new WorkerGroup<>(
                        "Job", driver, 1, SPECIFICATION, 5000, MASTER, driver::launchedCount);
        try {
            group.start();
            group.awaitWorkerRegistration();

            driver.events.onWorkerTerminated(new ResourceID("worker-1"), "exit code 137");

            Throwable reported =
                    assertThrows(ExecutionException.class, () -> group.getFailureFuture().get())
                            .getCause();
            assertEquals("Job worker worker-1 terminated: exit code 137", reported.getMessage());
        } finally {
            group.close("test finished");
        }
    }

    private static void awaitRequests(FakeDriver driver, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (driver.requests.get() < expected && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertFalse(driver.requests.get() < expected, "Driver did not receive the request");
    }

    private static final class FakeDriver implements ResourceManagerDriver<ResourceID> {
        private final AtomicInteger requests = new AtomicInteger();
        private final AtomicInteger releases = new AtomicInteger();
        private final AtomicInteger launched = new AtomicInteger();
        private final List<CompletableFuture<ResourceID>> pending = new CopyOnWriteArrayList<>();
        private volatile ResourceEventHandler<ResourceID> events;
        private volatile WorkerSpecification lastSpecification;
        private volatile boolean completeRequests = true;
        private volatile Throwable initializeFailure;
        private volatile boolean closed;
        private volatile ApplicationStatus finalStatus;
        private volatile String diagnostics;

        @Override
        public void initialize(
                ResourceEventHandler<ResourceID> resourceEventHandler,
                ScheduledExecutorService mainThreadExecutor,
                Executor ioExecutor,
                Supplier<String> masterAddress) {
            this.events = resourceEventHandler;
            if (initializeFailure != null) {
                resourceEventHandler.onError(initializeFailure);
            }
        }

        @Override
        public CompletableFuture<ResourceID> requestWorker(WorkerSpecification specification) {
            lastSpecification = specification;
            if (completeRequests) {
                requests.incrementAndGet();
                return CompletableFuture.completedFuture(
                        new ResourceID("worker-" + launched.incrementAndGet()));
            }
            CompletableFuture<ResourceID> future = new CompletableFuture<>();
            pending.add(future);
            requests.incrementAndGet();
            return future;
        }

        @Override
        public CompletableFuture<Void> releaseWorker(ResourceID worker) {
            releases.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void finish(ApplicationStatus status, String diagnostics) {
            this.finalStatus = status;
            this.diagnostics = diagnostics;
        }

        @Override
        public void close() {
            closed = true;
        }

        private int launchedCount() {
            return launched.get();
        }
    }
}
