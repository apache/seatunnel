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
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Keeps a job's dedicated worker count at its expected value after workers exit.
 *
 * <p>Dedicated mode differs from Application Mode: a worker that exits is replaced rather than
 * failing the job, so the job can recover from its checkpoint on the replacement. This class
 * maintains {@code live + pending == expected}, retries a failed replacement with exponential
 * backoff, and trips a circuit breaker when workers keep failing during startup so an undersized
 * heap cannot create an endless fork loop.
 *
 * <p>A replacement counts as a startup failure when it exits before the startup window ends, and a
 * launch request that fails counts immediately. Reaching the configured number of consecutive
 * startup failures fails the job through the supplied sink. A worker that survives the window
 * resets the counter.
 *
 * <p>This is the count side of the design's declarative resource management. Suspending {@code
 * applyResource} until a replacement is reported is handled by {@link DedicatedWorkerWaitQueue}:
 * the recovery loop wakes it through the optional {@code workerAvailable} listener and fails it
 * through the circuit breaker, so the two stay connected without sharing state.
 */
public final class DedicatedWorkerRecovery<WorkerType extends ResourceIDRetrievable>
        implements AutoCloseable {

    private final String ownerName;
    private final int expectedWorkerCount;
    private final Supplier<CompletableFuture<WorkerType>> launch;
    private final long initialBackoffMillis;
    private final long maxBackoffMillis;
    private final long startupWindowMillis;
    private final int maxConsecutiveFailures;
    private final Consumer<Throwable> circuitBreaker;
    private final Runnable workerAvailable;
    private final ScheduledExecutorService scheduler;

    private final Object lock = new Object();
    private final Map<String, Long> replacementLaunchNanos = new HashMap<>();
    private int liveWorkers;
    private int pendingLaunches;
    private int scheduledLaunches;
    private int consecutiveFailures;
    private boolean started;
    private boolean closed;

    /**
     * Creates the recovery loop for one job.
     *
     * @param ownerName owner description used in failure messages
     * @param expectedWorkerCount worker count the job must keep available
     * @param launch launches one replacement worker
     * @param initialBackoffMillis delay before the first replacement
     * @param maxBackoffMillis upper bound of the exponential backoff
     * @param startupWindowMillis how long a replacement must survive to reset the failure count
     * @param maxConsecutiveFailures consecutive startup failures that trip the breaker
     * @param circuitBreaker receives the failure that trips the breaker and fails the job
     */
    public DedicatedWorkerRecovery(
            String ownerName,
            int expectedWorkerCount,
            Supplier<CompletableFuture<WorkerType>> launch,
            long initialBackoffMillis,
            long maxBackoffMillis,
            long startupWindowMillis,
            int maxConsecutiveFailures,
            Consumer<Throwable> circuitBreaker) {
        this(
                ownerName,
                expectedWorkerCount,
                launch,
                initialBackoffMillis,
                maxBackoffMillis,
                startupWindowMillis,
                maxConsecutiveFailures,
                circuitBreaker,
                () -> {});
    }

    /**
     * Creates the recovery loop for one job and notifies a listener when a replacement is live.
     *
     * <p>The listener is meant to wake the job's pending slot requests: wiring it to {@link
     * DedicatedWorkerWaitQueue#workerAvailable(long)} lets the job's {@code applyResource} continue
     * on the replacement instead of failing while the old worker is gone. It runs on the recovery
     * thread and a failure in it never fails the replacement.
     *
     * @param ownerName owner description used in failure messages
     * @param expectedWorkerCount worker count the job must keep available
     * @param launch launches one replacement worker
     * @param initialBackoffMillis delay before the first replacement
     * @param maxBackoffMillis upper bound of the exponential backoff
     * @param startupWindowMillis how long a replacement must survive to reset the failure count
     * @param maxConsecutiveFailures consecutive startup failures that trip the breaker
     * @param circuitBreaker receives the failure that trips the breaker and fails the job
     * @param workerAvailable invoked once per replacement that is recorded as running
     */
    public DedicatedWorkerRecovery(
            String ownerName,
            int expectedWorkerCount,
            Supplier<CompletableFuture<WorkerType>> launch,
            long initialBackoffMillis,
            long maxBackoffMillis,
            long startupWindowMillis,
            int maxConsecutiveFailures,
            Consumer<Throwable> circuitBreaker,
            Runnable workerAvailable) {
        this.ownerName = Objects.requireNonNull(ownerName, "ownerName");
        this.launch = Objects.requireNonNull(launch, "launch");
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker, "circuitBreaker");
        this.workerAvailable = Objects.requireNonNull(workerAvailable, "workerAvailable");
        if (expectedWorkerCount <= 0) {
            throw new IllegalArgumentException("expectedWorkerCount must be positive");
        }
        if (initialBackoffMillis <= 0) {
            throw new IllegalArgumentException("initialBackoffMillis must be positive");
        }
        if (maxBackoffMillis < initialBackoffMillis) {
            throw new IllegalArgumentException(
                    "maxBackoffMillis must not be less than initialBackoffMillis");
        }
        if (startupWindowMillis <= 0) {
            throw new IllegalArgumentException("startupWindowMillis must be positive");
        }
        if (maxConsecutiveFailures <= 0) {
            throw new IllegalArgumentException("maxConsecutiveFailures must be positive");
        }
        this.expectedWorkerCount = expectedWorkerCount;
        this.initialBackoffMillis = initialBackoffMillis;
        this.maxBackoffMillis = maxBackoffMillis;
        this.startupWindowMillis = startupWindowMillis;
        this.maxConsecutiveFailures = maxConsecutiveFailures;
        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "seatunnel-dedicated-recovery");
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    /**
     * Declares how many workers the initial preparation started.
     *
     * @param liveWorkers workers launched by the preparation phase
     * @throws IllegalStateException when already started or closed
     * @throws IllegalArgumentException when the count is outside 1..expected
     */
    public void start(int liveWorkers) {
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException(ownerName + " recovery is closed");
            }
            if (started) {
                throw new IllegalStateException(ownerName + " recovery is already started");
            }
            if (liveWorkers <= 0 || liveWorkers > expectedWorkerCount) {
                throw new IllegalArgumentException(
                        "liveWorkers must be between 1 and " + expectedWorkerCount);
            }
            this.liveWorkers = liveWorkers;
            this.started = true;
        }
    }

    /**
     * Records that one worker exited and schedules its replacement after the current backoff.
     *
     * <p>An exit before the startup window ends counts as a startup failure; an exit after it
     * resets the failure counter. Ignored before {@link #start} and after {@link #close()}.
     *
     * @param worker the exited worker
     * @param diagnostics exit details, or null when none were reported
     */
    public void workerTerminated(WorkerType worker, String diagnostics) {
        String resourceId = worker.getResourceID().getResourceIdString();
        Throwable breakerFailure = null;
        synchronized (lock) {
            if (!started || closed) {
                return;
            }
            if (liveWorkers > 0) {
                liveWorkers--;
            }
            Long launchNanos = replacementLaunchNanos.remove(resourceId);
            boolean duringStartup =
                    launchNanos != null
                            && System.nanoTime() - launchNanos
                                    < TimeUnit.MILLISECONDS.toNanos(startupWindowMillis);
            if (duringStartup) {
                consecutiveFailures++;
            } else {
                consecutiveFailures = 0;
            }
            if (consecutiveFailures >= maxConsecutiveFailures) {
                closed = true;
                breakerFailure = startupFailure(resourceId, diagnostics);
            } else {
                scheduleDeficitsLocked();
            }
        }
        if (breakerFailure != null) {
            tripBreaker(breakerFailure);
        }
    }

    /** @return workers known to be running */
    public int liveWorkerCount() {
        synchronized (lock) {
            return liveWorkers;
        }
    }

    /** @return launched or scheduled workers not yet running */
    public int pendingWorkerCount() {
        synchronized (lock) {
            return pendingLaunches + scheduledLaunches;
        }
    }

    /** @return expected worker count this loop maintains */
    public int expectedWorkerCount() {
        return expectedWorkerCount;
    }

    /** Stops scheduling replacements and discards the result of in-flight launches. */
    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
        }
        scheduler.shutdownNow();
    }

    private void scheduleDeficitsLocked() {
        while (!closed && liveWorkers + pendingLaunches + scheduledLaunches < expectedWorkerCount) {
            long delay = backoffMillis(consecutiveFailures);
            try {
                scheduler.schedule(this::launchReplacement, delay, TimeUnit.MILLISECONDS);
                scheduledLaunches++;
            } catch (RejectedExecutionException e) {
                return;
            }
        }
    }

    private long backoffMillis(int failures) {
        long delay = initialBackoffMillis;
        for (int index = 0; index < failures; index++) {
            if (delay >= maxBackoffMillis / 2) {
                return maxBackoffMillis;
            }
            delay *= 2;
        }
        return Math.min(delay, maxBackoffMillis);
    }

    private void launchReplacement() {
        synchronized (lock) {
            scheduledLaunches--;
            if (closed) {
                return;
            }
            pendingLaunches++;
        }
        CompletableFuture<WorkerType> result;
        try {
            result = launch.get();
        } catch (RuntimeException e) {
            replacementFailed(e);
            return;
        }
        if (result == null) {
            replacementFailed(
                    new IllegalStateException(
                            "Worker launch function returned null for " + ownerName));
            return;
        }
        result.whenComplete(
                (worker, error) -> {
                    if (error != null) {
                        replacementFailed(error);
                    } else if (worker == null) {
                        replacementFailed(
                                new IllegalStateException(
                                        "Worker launch completed without a worker for "
                                                + ownerName));
                    } else {
                        replacementSucceeded(worker);
                    }
                });
    }

    private void replacementSucceeded(WorkerType worker) {
        String resourceId = worker.getResourceID().getResourceIdString();
        long launchedAtNanos = System.nanoTime();
        synchronized (lock) {
            if (closed) {
                return;
            }
            pendingLaunches--;
            liveWorkers++;
            replacementLaunchNanos.put(resourceId, launchedAtNanos);
        }
        try {
            workerAvailable.run();
        } catch (RuntimeException ignored) {
            // Waking pending slot requests must not fail the replacement itself.
        }
        try {
            scheduler.schedule(
                    () -> markStable(resourceId, launchedAtNanos),
                    startupWindowMillis,
                    TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) {
            // Recovery was closed while the replacement was launching.
        }
    }

    private void markStable(String resourceId, long launchedAtNanos) {
        synchronized (lock) {
            Long current = replacementLaunchNanos.get(resourceId);
            if (closed || current == null || current != launchedAtNanos) {
                return;
            }
            consecutiveFailures = 0;
        }
    }

    private void replacementFailed(Throwable error) {
        Throwable breakerFailure = null;
        synchronized (lock) {
            if (closed) {
                return;
            }
            pendingLaunches--;
            consecutiveFailures++;
            if (consecutiveFailures >= maxConsecutiveFailures) {
                closed = true;
                breakerFailure =
                        new IllegalStateException(
                                ownerName
                                        + " could not replace a worker after "
                                        + consecutiveFailures
                                        + " consecutive attempts",
                                error);
            } else {
                scheduleDeficitsLocked();
            }
        }
        if (breakerFailure != null) {
            tripBreaker(breakerFailure);
        }
    }

    private IllegalStateException startupFailure(String resourceId, String diagnostics) {
        return new IllegalStateException(
                ownerName
                        + " worker "
                        + resourceId
                        + " kept exiting during startup; failing after "
                        + consecutiveFailures
                        + " consecutive startup failures"
                        + (diagnostics == null ? "" : ": " + diagnostics));
    }

    private void tripBreaker(Throwable failure) {
        scheduler.shutdownNow();
        circuitBreaker.accept(failure);
    }
}
