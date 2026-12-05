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

import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerConfig;
import org.apache.seatunnel.engine.common.config.server.ResolvedWorkerPlan;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DedicatedWorkerResourcesTest {

    private static final long JOB_ID = 42;
    private static final Supplier<String> MASTER = () -> "127.0.0.1:5801";

    @Test
    void spreadsWorkersAcrossHostsAndConfirmsReservations() throws Exception {
        DedicatedHostAllocator allocator = allocator(2, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        List<Long> factoryJobs = new ArrayList<>();
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, factoryJobs::add);

        resources.prepare(5, null, null);
        resources.awaitWorkerRegistration();

        assertEquals(Collections.singletonList(JOB_ID), factoryJobs);
        assertEquals(3, resources.getPlan().getWorkerCount());
        assertEquals(2048, resources.getPlan().getWorkerSpecification().getMemoryMb());
        assertEquals(3, driver.launchHosts.size());
        assertEquals(
                2,
                new HashSet<>(driver.launchHosts).size(),
                "First workers of one job spread over the available hosts");
        assertEquals(3, allocator.workerCount(JOB_ID));
        assertEquals(
                0,
                allocator.reconcile(
                        "host-1",
                        new HashSet<>(Arrays.asList("worker-1", "worker-2", "worker-3"))));
        // Every launched worker was confirmed with its platform id, so a missing worker report
        // reclaims exactly that worker instead of leaving a permanent reservation.
        int reclaimed =
                allocator.reconcile("host-1", Collections.emptySet())
                        + allocator.reconcile("host-2", Collections.emptySet());
        assertEquals(3, reclaimed);

        resources.close();
        assertEquals(0, allocator.workerCount(JOB_ID));
        assertEquals(3, driver.releases.get());
        assertTrue(driver.stopWorkersCalled);
        assertTrue(driver.closed);
    }

    @Test
    void wakesSuspendedSlotRequestsWhenAReplacementIsLive() throws Exception {
        DedicatedHostAllocator allocator = allocator(1, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});
        resources.prepare(3, null, null);
        resources.awaitWorkerRegistration();
        assertEquals(2, resources.getLiveWorkerCount());

        CompletableFuture<Void> waiter = resources.getWaitQueue().awaitWorker(JOB_ID, 5000);
        assertFalse(waiter.isDone());

        driver.events.onWorkerTerminated(new ResourceID("worker-1"), "exit code 137");

        await(() -> resources.getLiveWorkerCount() == 2 && waiter.isDone());
        waiter.get(2, TimeUnit.SECONDS);
        resources.close();
        assertEquals(0, allocator.workerCount(JOB_ID));
    }

    @Test
    void releasesRequestsThatWaitedDuringPreparation() throws Exception {
        DedicatedHostAllocator allocator = allocator(1, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});
        resources.prepare(3, null, null);

        CompletableFuture<Void> waiter = resources.getWaitQueue().awaitWorker(JOB_ID, 5000);
        assertFalse(waiter.isDone());

        resources.awaitWorkerRegistration();

        waiter.get(2, TimeUnit.SECONDS);
        resources.close();
    }

    @Test
    void stopFailsRequestsWaitingForAReplacement() throws Exception {
        DedicatedHostAllocator allocator = allocator(1, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});
        resources.prepare(3, null, null);
        resources.awaitWorkerRegistration();
        CompletableFuture<Void> waiter = resources.getWaitQueue().awaitWorker(JOB_ID, 5000);

        resources.stop();

        Exception failure = assertThrows(Exception.class, () -> waiter.get(2, TimeUnit.SECONDS));
        assertTrue(
                rootMessage(failure).contains("is stopping"),
                "A stopping job must not leave slot requests waiting: " + rootMessage(failure));
        resources.close();
    }

    @Test
    void failsWhenNoHostCanPlaceEveryDerivedWorker() throws Exception {
        DedicatedHostAllocator allocator = allocator(1, 4096);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});

        resources.prepare(5, null, null);

        Exception failure = assertThrows(Exception.class, resources::awaitWorkerRegistration);
        assertTrue(
                rootMessage(failure).contains("No eligible host can place worker 3 of 3"),
                "Failure must name the worker that did not fit: " + rootMessage(failure));
        resources.close();
        assertEquals(0, allocator.workerCount(JOB_ID));
    }

    @Test
    void launchFailureReleasesTheReservation() throws Exception {
        DedicatedHostAllocator allocator = allocator(1, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        driver.launchFailure = new IllegalStateException("process agent unreachable");
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});

        resources.prepare(1, null, null);

        Exception failure = assertThrows(Exception.class, resources::awaitWorkerRegistration);
        assertTrue(rootMessage(failure).contains("process agent unreachable"));
        assertEquals(0, allocator.workerCount(JOB_ID));
        resources.close();
    }

    @Test
    void honorsTheJobsEligibleHosts() throws Exception {
        DedicatedHostAllocator allocator = allocator(2, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});

        resources.prepare(2, new WorkerSpecification(1024, 1, 2), Collections.singleton("host-2"));
        resources.awaitWorkerRegistration();

        assertEquals(Collections.singletonList("host-2"), driver.launchHosts);
        resources.close();
    }

    @Test
    void rejectsADriverThatCannotLaunchOnAChosenHost() {
        DedicatedHostAllocator allocator = allocator(1, 8192);
        PlainDriver driver = new PlainDriver();
        DedicatedWorkerResources<ResourceID> resources =
                new DedicatedWorkerResources<>(
                        JOB_ID,
                        config(),
                        allocator,
                        ignored -> driver,
                        MASTER,
                        driver::launchedCount);

        IllegalStateException failure =
                assertThrows(IllegalStateException.class, () -> resources.prepare(1, null, null));

        assertTrue(failure.getMessage().contains(PlainDriver.class.getName()));
        assertTrue(failure.getMessage().contains("HostAwareResourceManagerDriver"));
        assertTrue(driver.closed);
    }

    @Test
    void stopReleasesWorkersAndPendingReservations() throws Exception {
        DedicatedHostAllocator allocator = allocator(2, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});

        resources.prepare(3, null, null);
        resources.awaitWorkerRegistration();
        assertEquals(2, allocator.workerCount(JOB_ID));

        resources.stop();

        assertEquals(2, driver.releases.get());
        assertEquals(0, allocator.workerCount(JOB_ID));
        resources.close();
    }

    @Test
    void replacesAWorkerThatExitedAndFreesItsReservation() throws Exception {
        DedicatedHostAllocator allocator = allocator(1, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});
        resources.prepare(3, null, null);
        resources.awaitWorkerRegistration();
        assertEquals(2, driver.launchRequests.get());
        assertEquals(2, resources.getLiveWorkerCount());

        driver.events.onWorkerTerminated(new ResourceID("worker-1"), "exit code 137");

        await(() -> driver.launchRequests.get() == 3 && resources.getLiveWorkerCount() == 2);
        assertEquals(2, allocator.workerCount(JOB_ID));
        resources.close();
        assertEquals(0, allocator.workerCount(JOB_ID));
    }

    @Test
    void launchesOnlyWorkersMissingAfterAClaimedTakeover() throws Exception {
        DedicatedHostAllocator allocator = allocator(2, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        WorkerSpecification specification = new WorkerSpecification(2048, 1, 2);
        DedicatedWorkerResources<ResourceID> resources =
                new DedicatedWorkerResources<>(
                        JOB_ID,
                        config(),
                        allocator,
                        ignored -> driver,
                        MASTER,
                        () -> 2 + driver.launchedCount());

        resources.prepare(
                new ResolvedWorkerPlan(6, specification, 3),
                null,
                (claimedDriver, expectedWorkers, claimedSpecification) -> {
                    assertEquals(3, expectedWorkers);
                    assertEquals(specification, claimedSpecification);
                    allocator.adopt(JOB_ID, "host-1", claimedSpecification, "existing-1");
                    allocator.adopt(JOB_ID, "host-1", claimedSpecification, "existing-2");
                    return 2;
                });
        resources.awaitWorkerRegistration();

        assertEquals(1, driver.launchRequests.get());
        assertEquals(1, driver.launchedCount());
        assertEquals(3, allocator.workerCount(JOB_ID));
        resources.close();
        assertEquals(0, allocator.workerCount(JOB_ID));
    }

    @Test
    void closeBeforeRegistrationPublishesAnAbortedResult() throws Exception {
        DedicatedHostAllocator allocator = allocator(1, 8192);
        FakeHostAwareDriver driver = new FakeHostAwareDriver();
        driver.completeRequests = false;
        DedicatedWorkerResources<ResourceID> resources =
                resources(allocator, driver, ignored -> {});

        resources.prepare(1, null, null);
        awaitLaunches(driver, 1);
        resources.close();

        assertEquals(ApplicationStatus.FAILED, driver.finalStatus);
        assertEquals(0, allocator.workerCount(JOB_ID));
        assertTrue(driver.closed);
    }

    private static DedicatedWorkerResources<ResourceID> resources(
            DedicatedHostAllocator allocator,
            FakeHostAwareDriver driver,
            java.util.function.LongConsumer factoryJobIds) {
        return new DedicatedWorkerResources<>(
                JOB_ID,
                config(),
                allocator,
                jobId -> {
                    factoryJobIds.accept(jobId);
                    return driver;
                },
                MASTER,
                driver::launchedCount);
    }

    private static DedicatedWorkerConfig config() {
        return DedicatedWorkerConfig.builder()
                .defaultMemoryMb(2048)
                .defaultCpuCores(1)
                .defaultSlots(2)
                .startupTimeoutMillis(5000)
                .maxConcurrentLaunchesPerHost(2)
                .portRange("0")
                .restartBackoffMillis(10L)
                .restartBackoffMaxMillis(20L)
                .maxConsecutiveStartupFailures(3)
                .build();
    }

    private static DedicatedHostAllocator allocator(int hostCount, int memoryMb) {
        DedicatedHostAllocator allocator = new DedicatedHostAllocator();
        for (int index = 1; index <= hostCount; index++) {
            allocator.registerHost("host-" + index, memoryMb);
        }
        return allocator;
    }

    private static void await(java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "Condition not reached before the deadline");
    }

    private static void awaitLaunches(FakeHostAwareDriver driver, int expected)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (driver.launchRequests.get() < expected && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertFalse(
                driver.launchRequests.get() < expected,
                "Driver did not receive the launch request");
    }

    private static String rootMessage(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        return String.valueOf(current.getMessage());
    }

    /** Host-aware driver whose launch outcome is controlled by the test. */
    private static final class FakeHostAwareDriver
            implements HostAwareResourceManagerDriver<ResourceID> {
        private final AtomicInteger launchRequests = new AtomicInteger();
        private final AtomicInteger launched = new AtomicInteger();
        private final AtomicInteger releases = new AtomicInteger();
        private final List<String> launchHosts = new CopyOnWriteArrayList<>();
        private final List<CompletableFuture<ResourceID>> pending = new CopyOnWriteArrayList<>();
        private volatile boolean completeRequests = true;
        private volatile RuntimeException launchFailure;
        private volatile ResourceEventHandler<ResourceID> events;
        private volatile boolean stopWorkersCalled;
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
        }

        @Override
        public CompletableFuture<ResourceID> requestWorker(WorkerSpecification specification) {
            throw new AssertionError("Dedicated launches must name a host");
        }

        @Override
        public CompletableFuture<ResourceID> requestWorker(
                WorkerSpecification specification, String hostId) {
            launchRequests.incrementAndGet();
            launchHosts.add(hostId);
            if (launchFailure != null) {
                CompletableFuture<ResourceID> failed = new CompletableFuture<>();
                failed.completeExceptionally(launchFailure);
                return failed;
            }
            if (!completeRequests) {
                CompletableFuture<ResourceID> future = new CompletableFuture<>();
                pending.add(future);
                return future;
            }
            return CompletableFuture.completedFuture(
                    new ResourceID("worker-" + launched.incrementAndGet()));
        }

        @Override
        public CompletableFuture<Void> releaseWorker(ResourceID worker) {
            releases.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void stopWorkers() {
            stopWorkersCalled = true;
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

    /** Driver without host selection, which cannot back dedicated workers. */
    private static final class PlainDriver implements ResourceManagerDriver<ResourceID> {
        private final AtomicInteger launched = new AtomicInteger();
        private volatile boolean closed;

        @Override
        public void initialize(
                ResourceEventHandler<ResourceID> resourceEventHandler,
                ScheduledExecutorService mainThreadExecutor,
                Executor ioExecutor,
                Supplier<String> masterAddress) {}

        @Override
        public CompletableFuture<ResourceID> requestWorker(WorkerSpecification specification) {
            return CompletableFuture.completedFuture(
                    new ResourceID("worker-" + launched.incrementAndGet()));
        }

        @Override
        public CompletableFuture<Void> releaseWorker(ResourceID worker) {
            return CompletableFuture.completedFuture(null);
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
