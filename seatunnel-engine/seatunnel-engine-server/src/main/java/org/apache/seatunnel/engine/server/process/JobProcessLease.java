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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A child may outlive a stopped worker even though its stdin is still open. Keep a deadline in the
 * child JVM, independent of task threads and the parent's clock. Check it at sink boundaries too:
 * after a whole-process suspension a writer can run before the watchdog wakes up.
 */
public final class JobProcessLease {
    // Null in a normal worker, including workers using thread mode.
    private static volatile JobProcessLease current;

    /** Lease validity window in nanoseconds (monotonic {@link System#nanoTime()} units). */
    private final long duration;
    // Both deadlines start at the last confirmed request. Waiting never extends write permission.
    private final long haltAfter;
    // Terminal even when termination is still in progress. Transitions under this monitor
    // so no delayed renewal can wake a writer after revocation.
    private volatile boolean stopped;
    private final Runnable terminate;
    /**
     * Monotonic {@link System#nanoTime()} timestamp at which the last confirmed renewal request was
     * sent (never when its reply arrived). Written only by the single watchdog thread; read by sink
     * threads via {@link #check()}.
     */
    private volatile long grantedAt;

    JobProcessLease(long duration, long now, Runnable terminate) {
        this(duration, duration, now, terminate);
    }

    JobProcessLease(long duration, long haltAfter, long now, Runnable terminate) {
        this.duration = duration;
        this.haltAfter = haltAfter;
        this.grantedAt = now;
        this.terminate = terminate;
    }

    /** The worker's ownership RPC budget and the child's write window must agree. */
    static long writeMillis(long haltMillis) {
        return Math.min(5000L, haltMillis);
    }

    static void start(JobProcessChannel channel, long haltMillis, Runnable terminate) {
        JobProcessLease lease =
                new JobProcessLease(
                        TimeUnit.MILLISECONDS.toNanos(writeMillis(haltMillis)),
                        TimeUnit.MILLISECONDS.toNanos(haltMillis),
                        System.nanoTime(),
                        terminate);
        current = lease;
        Thread watchdog = new Thread(() -> lease.watch(channel), "job-process-lease");
        watchdog.setDaemon(true);
        watchdog.start();
    }

    /** No IPC or distributed lock on the row path. */
    public static void check() {
        JobProcessLease lease = current;
        if (lease != null) {
            lease.awaitPermission();
        }
    }

    // Only the expired path waits. The watchdog handles renewal independently of sink threads.
    // Recheck on every wakeup, including after suspension of the entire child JVM.
    void awaitPermission() {
        if (!stopped && remaining(System.nanoTime()) > 0) {
            return;
        }
        synchronized (this) {
            while (!stopped) {
                long now = System.nanoTime();
                if (remaining(now) > 0) {
                    return;
                }
                long budget = untilHalt(now);
                if (budget <= 0) {
                    break;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, budget);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("Interrupted while waiting for job ownership");
                }
            }
        }
        stop();
        throw new CancellationException("Job process lease lost");
    }

    // A sink and the watchdog can discover expiry together. Invoke the termination hook once
    // and outside the monitor because it may perform cgroup IO.
    private void stop() {
        synchronized (this) {
            if (stopped) {
                return;
            }
            stopped = true;
            notifyAll();
        }
        terminate.run();
    }

    private long untilHalt(long now) {
        return haltAfter - (now - grantedAt);
    }

    /** Remaining nanoseconds before expiry relative to monotonic timestamp {@code now}. */
    long remaining(long now) {
        return duration - (now - grantedAt);
    }

    // A reply queued across the write deadline cannot unfreeze a sink. Require a new
    // ownership check initiated after that deadline, even if the old reply was positive.
    synchronized boolean renew(long sent, long received) {
        if (stopped
                || untilHalt(received) <= 0
                || received - sent >= duration
                || (remaining(received) <= 0 && remaining(sent) > 0)) {
            return false;
        }
        grantedAt = sent;
        notifyAll();
        return true;
    }

    /**
     * Renews at most one {@code lease} RPC at a time within the remaining budget. A {@code false}
     * reply means confirmed revocation and halts immediately; an {@link ExecutionException} (for
     * example, a transient transport error or {@code RETRYABLE} master-switch lookup) retries
     * without extending {@link #grantedAt}. The hard deadline or interruption ends the watch.
     */
    void watch(JobProcessChannel channel) {
        try {
            long delay = duration / 5;
            while (!stopped) {
                TimeUnit.NANOSECONDS.sleep(Math.min(delay, untilHalt(System.nanoTime())));
                long sent = System.nanoTime();
                long budget = untilHalt(sent);
                if (budget <= 0) {
                    return;
                }
                delay = duration / 5;
                try {
                    // Serialization shares a lock with task RPCs. Do not block the watchdog
                    // itself waiting to enqueue a request.
                    if (!CompletableFuture.supplyAsync(() -> channel.<Boolean>request("lease"))
                            .thenCompose(reply -> reply)
                            .get(budget, TimeUnit.NANOSECONDS)) {
                        return;
                    }
                    if (!renew(sent, System.nanoTime())) {
                        // Discard a stale response and recheck immediately within the same budget.
                        delay = 0;
                    }
                } catch (ExecutionException retryable) {
                    // A transient RPC failure cannot extend the previous grant.
                }
            }
        } catch (InterruptedException | TimeoutException expired) {
            // Fail closed on loss of the watcher or its only outstanding request.
        } finally {
            stop();
        }
    }
}
