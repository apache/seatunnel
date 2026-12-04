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
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Suspends a job's slot request while its dedicated workers are being replaced.
 *
 * <p>When a dedicated worker exits, its job's {@code applyResource} would otherwise fail at once
 * with {@code NoEnoughResourceException} even though a replacement is already on its way. A caller
 * asks this queue to wait instead: the future completes when a replacement worker registers, or
 * completes exceptionally with the same exception after the timeout, which keeps the caller's
 * failure semantics unchanged. The circuit breaker fails the job's waiters immediately, so a job
 * that is already failing does not wait for a full timeout first.
 *
 * <p>Waits are per job, not global: every job waits only for its own workers, and a worker that
 * belongs to another job never wakes this job's waiters.
 */
public final class DedicatedWorkerWaitQueue implements AutoCloseable {

    private final Map<Long, List<Waiter>> waiters = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler;
    private volatile boolean closed;

    public DedicatedWorkerWaitQueue() {
        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "seatunnel-dedicated-wait");
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    /**
     * Waits until a replacement worker of the job registers.
     *
     * @param jobId job whose replacement is in progress
     * @param timeoutMillis longest wait before the request fails
     * @return a future completed when a worker is available, or failed on timeout, job failure or
     *     queue close
     */
    public CompletableFuture<Void> awaitWorker(long jobId, long timeoutMillis) {
        if (jobId <= 0) {
            throw new IllegalArgumentException("jobId must be positive");
        }
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be positive");
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        Waiter waiter = new Waiter(future, timeoutMillis);
        if (closed) {
            future.completeExceptionally(
                    new NoEnoughResourceException(
                            "Dedicated worker wait queue is closed; job "
                                    + jobId
                                    + " cannot wait for a replacement"));
            return future;
        }
        waiters.compute(
                jobId,
                (id, current) -> {
                    List<Waiter> list = current == null ? new ArrayList<>() : current;
                    list.add(waiter);
                    return list;
                });
        try {
            waiter.timeout =
                    scheduler.schedule(
                            () -> timeout(jobId, waiter), timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            remove(jobId, waiter);
            future.completeExceptionally(
                    new NoEnoughResourceException(
                            "Dedicated worker wait queue is closed; job "
                                    + jobId
                                    + " cannot wait for a replacement",
                            e));
        }
        return future;
    }

    /**
     * Wakes every waiter of a job after one of its workers registered.
     *
     * @param jobId job that gained a worker
     */
    public void workerAvailable(long jobId) {
        List<Waiter> ready = waiters.remove(jobId);
        if (ready == null) {
            return;
        }
        for (Waiter waiter : ready) {
            waiter.complete();
        }
    }

    /**
     * Fails every waiter of a job, for example when its replacement loop trips the circuit breaker.
     *
     * @param jobId failing job
     * @param cause failure reported to the waiters
     */
    public void failJob(long jobId, Throwable cause) {
        List<Waiter> failed = waiters.remove(jobId);
        if (failed == null) {
            return;
        }
        for (Waiter waiter : failed) {
            waiter.fail(cause);
        }
    }

    /** @return jobs that currently have at least one waiter */
    public int waitingJobs() {
        return waiters.size();
    }

    @Override
    public void close() {
        closed = true;
        scheduler.shutdownNow();
        for (Long jobId : new ArrayList<>(waiters.keySet())) {
            failJob(
                    jobId,
                    new NoEnoughResourceException(
                            "Dedicated worker wait queue closed before job "
                                    + jobId
                                    + " obtained a replacement worker"));
        }
    }

    private void timeout(long jobId, Waiter waiter) {
        if (remove(jobId, waiter)) {
            waiter.fail(
                    new NoEnoughResourceException(
                            "No dedicated worker registered for job "
                                    + jobId
                                    + " within "
                                    + waiter.timeoutMillis
                                    + " ms"));
        }
    }

    private boolean remove(long jobId, Waiter waiter) {
        boolean[] removed = {false};
        waiters.computeIfPresent(
                jobId,
                (id, current) -> {
                    removed[0] = current.remove(waiter);
                    return current.isEmpty() ? null : current;
                });
        return removed[0];
    }

    private static final class Waiter {

        private final CompletableFuture<Void> future;
        private final long timeoutMillis;
        private volatile ScheduledFuture<?> timeout;

        private Waiter(CompletableFuture<Void> future, long timeoutMillis) {
            this.future = future;
            this.timeoutMillis = timeoutMillis;
        }

        private void complete() {
            cancelTimeout();
            future.complete(null);
        }

        private void fail(Throwable cause) {
            cancelTimeout();
            future.completeExceptionally(cause);
        }

        private void cancelTimeout() {
            ScheduledFuture<?> current = timeout;
            if (current != null) {
                current.cancel(false);
            }
        }
    }
}
