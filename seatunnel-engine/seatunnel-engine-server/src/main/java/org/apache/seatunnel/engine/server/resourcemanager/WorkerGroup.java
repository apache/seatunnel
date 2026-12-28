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

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * Owns the provisioning lifecycle of a fixed set of externally launched workers.
 *
 * <p>This is the reusable part of Application Mode: call the platform driver to launch the expected
 * number of workers, wait within a deadline for all of them to register through the Engine
 * heartbeat path, report the first asynchronous failure, and release every worker on shutdown. It
 * deliberately knows nothing about Hazelcast, slots or job scheduling so that a coordinator can
 * also use it for a group of workers dedicated to one job.
 *
 * <p>A group is used once. {@link #start()} is non-blocking; callers then call {@link
 * #awaitWorkerRegistration()} before using the workers. {@link #stop()} may be called concurrently
 * with startup and is idempotent. A driver callback may arrive after the group has stopped and is
 * ignored.
 */
@Slf4j
public final class WorkerGroup<WorkerType extends ResourceIDRetrievable>
        implements ResourceEventHandler<WorkerType> {

    private static final long STARTUP_SHUTDOWN_TIMEOUT_SECONDS = 10;

    /** Human-readable owner used in log and failure messages, for example "Application". */
    private final String ownerName;

    private final ResourceManagerDriver<WorkerType> driver;
    private final int expectedWorkerCount;
    private final int alreadyStartedWorkers;
    private final WorkerSpecification workerSpecification;
    private final long startupTimeoutMillis;
    private final Supplier<String> masterAddress;
    private final IntSupplier registeredWorkerCount;
    private final Function<WorkerSpecification, CompletableFuture<WorkerType>> workerRequest;
    private final BiConsumer<WorkerType, String> terminationHandler;

    private final List<CompletableFuture<WorkerType>> requests = new CopyOnWriteArrayList<>();
    private final List<WorkerType> workers = new CopyOnWriteArrayList<>();
    private final CompletableFuture<Void> workersReady = new CompletableFuture<>();
    private final ExecutorService startup;
    private final ScheduledExecutorService mainThreadExecutor;
    private final ExecutorService ioExecutor;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean stopped = new AtomicBoolean();
    private final AtomicBoolean resultPublished = new AtomicBoolean();
    private final CompletableFuture<Void> failureFuture = new CompletableFuture<>();

    private volatile long startupDeadline;

    /**
     * Creates the lifecycle owner for one group of workers.
     *
     * @param ownerName owner description used in messages, for example "Application"
     * @param driver platform driver that launches and releases the workers
     * @param expectedWorkerCount positive number of workers to launch
     * @param workerSpecification immutable resource envelope requested for every worker
     * @param startupTimeoutMillis positive deadline for driver initialization and registration
     * @param masterAddress supplies the current master endpoint reported to the driver
     * @param registeredWorkerCount reports how many group workers have registered with Engine
     */
    public WorkerGroup(
            String ownerName,
            ResourceManagerDriver<WorkerType> driver,
            int expectedWorkerCount,
            WorkerSpecification workerSpecification,
            long startupTimeoutMillis,
            Supplier<String> masterAddress,
            IntSupplier registeredWorkerCount) {
        this(
                ownerName,
                driver,
                expectedWorkerCount,
                workerSpecification,
                startupTimeoutMillis,
                masterAddress,
                registeredWorkerCount,
                driver::requestWorker);
    }

    /**
     * Creates the lifecycle owner with a custom launch function.
     *
     * <p>Dedicated scheduling passes a function that reserves host capacity before requesting the
     * worker, so the cluster-wide ledger stays authoritative while this group still owns the common
     * wait, failure and release semantics.
     *
     * @param ownerName owner description used in messages, for example "Application"
     * @param driver platform driver that releases and closes the workers
     * @param expectedWorkerCount positive number of workers to launch
     * @param workerSpecification immutable resource envelope requested for every worker
     * @param startupTimeoutMillis positive deadline for driver initialization and registration
     * @param masterAddress supplies the current master endpoint reported to the driver
     * @param registeredWorkerCount reports how many group workers have registered with Engine
     * @param workerRequest launches one worker and returns its platform identity
     */
    public WorkerGroup(
            String ownerName,
            ResourceManagerDriver<WorkerType> driver,
            int expectedWorkerCount,
            WorkerSpecification workerSpecification,
            long startupTimeoutMillis,
            Supplier<String> masterAddress,
            IntSupplier registeredWorkerCount,
            Function<WorkerSpecification, CompletableFuture<WorkerType>> workerRequest) {
        this(
                ownerName,
                driver,
                expectedWorkerCount,
                workerSpecification,
                startupTimeoutMillis,
                masterAddress,
                registeredWorkerCount,
                workerRequest,
                null);
    }

    /**
     * Creates the lifecycle owner with a custom launch function and termination policy.
     *
     * <p>Dedicated scheduling replaces a worker that exited instead of failing the owning job, so
     * it supplies a handler that rebuilds the worker. The default handler fails the group,
     * preserving Application Mode behaviour.
     *
     * @param ownerName owner description used in messages, for example "Application"
     * @param driver platform driver that releases and closes the workers
     * @param expectedWorkerCount positive number of workers to launch
     * @param workerSpecification immutable resource envelope requested for every worker
     * @param startupTimeoutMillis positive deadline for driver initialization and registration
     * @param masterAddress supplies the current master endpoint reported to the driver
     * @param registeredWorkerCount reports how many group workers have registered with Engine
     * @param workerRequest launches one worker and returns its platform identity
     * @param terminationHandler handles a worker that exited after startup; null fails the group
     */
    public WorkerGroup(
            String ownerName,
            ResourceManagerDriver<WorkerType> driver,
            int expectedWorkerCount,
            WorkerSpecification workerSpecification,
            long startupTimeoutMillis,
            Supplier<String> masterAddress,
            IntSupplier registeredWorkerCount,
            Function<WorkerSpecification, CompletableFuture<WorkerType>> workerRequest,
            BiConsumer<WorkerType, String> terminationHandler) {
        this(
                ownerName,
                driver,
                expectedWorkerCount,
                workerSpecification,
                startupTimeoutMillis,
                masterAddress,
                registeredWorkerCount,
                workerRequest,
                terminationHandler,
                0);
    }

    /**
     * Creates the lifecycle owner with a custom launch function, termination policy and workers
     * that are already running.
     *
     * <p>A dedicated job recovered after a coordinator change adopts the child processes it already
     * owns; only the missing count is launched here, while registration still waits for the full
     * expected count.
     *
     * @param ownerName owner description used in messages, for example "Application"
     * @param driver platform driver that releases and closes the workers
     * @param expectedWorkerCount positive number of workers the job must end up with
     * @param workerSpecification immutable resource envelope requested for every worker
     * @param startupTimeoutMillis positive deadline for driver initialization and registration
     * @param masterAddress supplies the current master endpoint reported to the driver
     * @param registeredWorkerCount reports how many group workers have registered with Engine
     * @param workerRequest launches one worker and returns its platform identity
     * @param terminationHandler handles a worker that exited after startup; null fails the group
     * @param alreadyStartedWorkers workers that are already running and must not be launched again
     */
    public WorkerGroup(
            String ownerName,
            ResourceManagerDriver<WorkerType> driver,
            int expectedWorkerCount,
            WorkerSpecification workerSpecification,
            long startupTimeoutMillis,
            Supplier<String> masterAddress,
            IntSupplier registeredWorkerCount,
            Function<WorkerSpecification, CompletableFuture<WorkerType>> workerRequest,
            BiConsumer<WorkerType, String> terminationHandler,
            int alreadyStartedWorkers) {
        this.ownerName = Objects.requireNonNull(ownerName, "ownerName");
        this.driver = Objects.requireNonNull(driver, "driver");
        this.workerRequest = Objects.requireNonNull(workerRequest, "workerRequest");
        if (expectedWorkerCount <= 0) {
            throw new IllegalArgumentException("Expected worker count must be positive");
        }
        if (alreadyStartedWorkers < 0 || alreadyStartedWorkers > expectedWorkerCount) {
            throw new IllegalArgumentException(
                    "Already started workers must be between 0 and " + expectedWorkerCount);
        }
        if (startupTimeoutMillis <= 0) {
            throw new IllegalArgumentException("Startup timeout must be positive");
        }
        this.expectedWorkerCount = expectedWorkerCount;
        this.alreadyStartedWorkers = alreadyStartedWorkers;
        this.workerSpecification =
                Objects.requireNonNull(workerSpecification, "workerSpecification");
        this.startupTimeoutMillis = startupTimeoutMillis;
        this.masterAddress = Objects.requireNonNull(masterAddress, "masterAddress");
        this.registeredWorkerCount =
                Objects.requireNonNull(registeredWorkerCount, "registeredWorkerCount");
        this.terminationHandler =
                terminationHandler == null ? this::failOnWorkerTerminated : terminationHandler;
        this.mainThreadExecutor =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "seatunnel-resource-events");
                            thread.setDaemon(true);
                            return thread;
                        });
        this.ioExecutor =
                Executors.newFixedThreadPool(
                        // Keep at least two IO threads so a single-worker group still has a thread
                        // left to release its worker while a platform heartbeat is blocked, and
                        // cap platform IO concurrency at 8.
                        Math.max(2, Math.min(8, expectedWorkerCount)),
                        runnable -> {
                            Thread thread = new Thread(runnable, "seatunnel-resource-io");
                            thread.setDaemon(true);
                            return thread;
                        });
        this.startup =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable,
                                            "seatunnel-"
                                                    + ownerName.toLowerCase(Locale.ROOT)
                                                    + "-resources-startup");
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    /**
     * Initializes the driver and requests all workers without blocking the calling thread.
     *
     * <p>The driver may report a failure at any time; the first failure completes {@link
     * #getFailureFuture()} and later failures are ignored. The group must be stopped even when
     * startup fails.
     */
    public void start() {
        startupDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(startupTimeoutMillis);
        Runnable startWorkersAndAwaitRegistration =
                () -> {
                    try {
                        driver.initialize(this, mainThreadExecutor, ioExecutor, masterAddress);
                        for (int index = alreadyStartedWorkers;
                                index < expectedWorkerCount;
                                index++) {
                            if (stopped.get()) {
                                throw new CancellationException(ownerName + " resources stopped");
                            }
                            checkFailure();
                            CompletableFuture<WorkerType> request =
                                    workerRequest.apply(workerSpecification);
                            if (request == null) {
                                throw new IllegalStateException(
                                        "Worker request function returned null for "
                                                + ownerName.toLowerCase(Locale.ROOT)
                                                + " worker "
                                                + (index + 1));
                            }
                            requests.add(request);
                            if (stopped.get()) {
                                request.cancel(true);
                            }
                        }
                        awaitWorkerRegistration(startupDeadline);
                        workersReady.complete(null);
                    } catch (Throwable error) {
                        workersReady.completeExceptionally(error);
                        onError(error);
                    } finally {
                        startup.shutdown();
                    }
                };
        startup.execute(startWorkersAndAwaitRegistration);
    }

    /**
     * Waits for driver initialization and for every worker to register within the startup timeout.
     *
     * @throws TimeoutException when the deadline expires
     * @throws ExecutionException when the driver or a worker reported a failure
     */
    public void awaitWorkerRegistration() throws Exception {
        try {
            workersReady.get(
                    Math.max(0, startupDeadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw new TimeoutException(
                    "Timed out initializing "
                            + ownerName.toLowerCase(Locale.ROOT)
                            + " resources and workers");
        }
    }

    /**
     * Completes when startup or worker registration fails; never completes on normal shutdown.
     *
     * @return the shared failure future owned by this group
     */
    public CompletableFuture<Void> getFailureFuture() {
        return failureFuture;
    }

    /**
     * Stops allocation and releases every worker before the owning coordinator stops.
     *
     * <p>Safe to call repeatedly, from any thread, and concurrently with startup. Cleanup failures
     * are aggregated and thrown after every release has been attempted.
     *
     * @throws Exception when startup cannot stop or a worker cannot be released
     */
    public void stop() throws Exception {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        Exception cleanupFailure = null;
        startup.shutdownNow();
        try {
            if (!startup.awaitTermination(STARTUP_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                cleanupFailure = new TimeoutException(ownerName + " resource startup did not stop");
            }
        } catch (InterruptedException e) {
            cleanupFailure = e;
        }
        workersReady.cancel(false);
        for (CompletableFuture<WorkerType> request : requests) {
            if (!request.isDone()) {
                request.cancel(true);
            }
        }

        List<CompletableFuture<Void>> releases = new ArrayList<>();
        for (WorkerType worker : workers) {
            try {
                releases.add(driver.releaseWorker(worker));
            } catch (RuntimeException e) {
                cleanupFailure = ExceptionUtils.collect(cleanupFailure, e);
            }
        }
        try {
            CompletableFuture.allOf(releases.toArray(new CompletableFuture[0])).get();
        } catch (Exception e) {
            cleanupFailure = ExceptionUtils.collect(cleanupFailure, e);
        }
        try {
            driver.stopWorkers();
        } catch (Exception e) {
            cleanupFailure = ExceptionUtils.collect(cleanupFailure, e);
        }
        if (cleanupFailure != null) {
            throw cleanupFailure;
        }
    }

    /**
     * Publishes the terminal outcome through the driver exactly once.
     *
     * @param status terminal outcome
     * @param diagnostics failure details, or empty when there is none
     * @throws Exception when the platform cannot accept the result
     * @throws IllegalStateException when the result has already been published
     */
    public void finish(ApplicationStatus status, String diagnostics) throws Exception {
        if (!resultPublished.compareAndSet(false, true)) {
            throw new IllegalStateException(ownerName + " result has already been published");
        }
        driver.finish(status, diagnostics);
    }

    /**
     * Stops the group, publishes an aborted result if needed, closes the driver and executors.
     *
     * <p>Every step is attempted even if an earlier one fails. A driver callback after this method
     * starts is ignored.
     *
     * @param abortDiagnostics result diagnostics used when the outcome was never published
     * @throws Exception aggregated cleanup failure
     */
    public void close(String abortDiagnostics) throws Exception {
        Exception cleanupFailure = null;
        try {
            stop();
        } catch (Exception e) {
            cleanupFailure = e;
        }
        if (!resultPublished.get()) {
            try {
                finish(ApplicationStatus.FAILED, abortDiagnostics);
            } catch (Exception e) {
                cleanupFailure = ExceptionUtils.collect(cleanupFailure, e);
            }
        }
        try {
            driver.close();
        } catch (Exception e) {
            cleanupFailure = ExceptionUtils.collect(cleanupFailure, e);
        } finally {
            mainThreadExecutor.shutdownNow();
            ioExecutor.shutdownNow();
        }
        if (cleanupFailure != null) {
            throw cleanupFailure;
        }
    }

    /** Records the first failure without blocking a driver callback on resource cleanup. */
    @Override
    public void onError(Throwable error) {
        if (!stopped.get() && failure.compareAndSet(null, error)) {
            failureFuture.completeExceptionally(error);
        }
    }

    /**
     * Launches one worker after startup, for example to replace a worker that exited.
     *
     * <p>Uses the same launch function as startup and registers the worker for release on stop.
     * Completion means the platform accepted the launch; registration is observed by the caller.
     *
     * @return a future with the launched worker's platform identity
     * @throws IllegalStateException when the group has already stopped
     */
    public CompletableFuture<WorkerType> startAdditionalWorker() {
        if (stopped.get()) {
            throw new IllegalStateException(ownerName + " has already been stopped");
        }
        CompletableFuture<WorkerType> request = workerRequest.apply(workerSpecification);
        if (request == null) {
            throw new IllegalStateException(
                    "Worker request function returned null for " + ownerName);
        }
        requests.add(request);
        request.whenComplete(
                (worker, error) -> {
                    if (error == null && worker != null) {
                        workers.add(worker);
                    }
                });
        if (stopped.get()) {
            request.cancel(true);
        }
        return request;
    }

    /** Handles an unexpected worker exit after startup. */
    @Override
    public void onWorkerTerminated(WorkerType worker, String diagnostics) {
        if (stopped.get()) {
            return;
        }
        terminationHandler.accept(worker, diagnostics);
    }

    private void failOnWorkerTerminated(WorkerType worker, String diagnostics) {
        onError(
                new IllegalStateException(
                        ownerName
                                + " worker "
                                + worker.getResourceID().getResourceIdString()
                                + " terminated: "
                                + diagnostics));
    }

    private void awaitWorkerRegistration(long deadlineNanos) throws Exception {
        for (CompletableFuture<WorkerType> request : requests) {
            workers.add(await(request, deadlineNanos));
        }
        while (registeredWorkerCount.getAsInt() < expectedWorkerCount) {
            checkFailure();
            checkDeadline(deadlineNanos);
            TimeUnit.MILLISECONDS.sleep(100);
        }
        checkFailure();
    }

    private void checkFailure() throws ExecutionException {
        Throwable reported = failure.get();
        if (reported != null) {
            throw new ExecutionException(reported);
        }
    }

    private <T> T await(Future<T> future, long deadlineNanos) throws Exception {
        while (!future.isDone()) {
            checkFailure();
            checkDeadline(deadlineNanos);
            try {
                return future.get(100, TimeUnit.MILLISECONDS);
            } catch (TimeoutException ignored) {
                // Recheck asynchronous driver failures until startup completes or times out.
            }
        }
        return future.get();
    }

    private void checkDeadline(long deadlineNanos) throws TimeoutException {
        if (System.nanoTime() >= deadlineNanos) {
            throw new TimeoutException(
                    "Timed out starting "
                            + expectedWorkerCount
                            + " "
                            + ownerName.toLowerCase(Locale.ROOT)
                            + " workers");
        }
    }
}
