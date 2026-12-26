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

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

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
    /** Terminal action invoked once on lease expiry or confirmed ownership revocation. */
    private final Runnable terminate;
    /**
     * Monotonic {@link System#nanoTime()} timestamp at which the last confirmed renewal request was
     * sent (never when its reply arrived). Written only by the single watchdog thread; read by sink
     * threads via {@link #check()}.
     */
    private volatile long grantedAt;

    JobProcessLease(long duration, long now, Runnable terminate) {
        this.duration = duration;
        this.grantedAt = now;
        this.terminate = terminate;
    }

    static void start(JobProcessChannel channel, long millis, Runnable terminate) {
        JobProcessLease lease =
                new JobProcessLease(
                        TimeUnit.MILLISECONDS.toNanos(millis), System.nanoTime(), terminate);
        current = lease;
        Thread watchdog = new Thread(() -> lease.watch(channel), "job-process-lease");
        watchdog.setDaemon(true);
        watchdog.start();
    }

    /** No IPC or distributed lock on the row path. */
    public static void check() {
        JobProcessLease lease = current;
        if (lease != null && lease.remaining(System.nanoTime()) <= 0) {
            lease.terminate.run();
        }
    }

    /** Remaining nanoseconds before expiry relative to monotonic timestamp {@code now}. */
    long remaining(long now) {
        return duration - (now - grantedAt);
    }

    /**
     * Advances {@link #grantedAt} to {@code sent} (monotonic nanoseconds) only if the prior grant
     * was still valid at {@code received} and the round-trip itself stayed within {@link
     * #duration}. Only the watchdog calls this method.
     */
    boolean renew(long sent, long received) {
        if (remaining(received) <= 0 || received - sent >= duration) {
            return false;
        }
        grantedAt = sent;
        return true;
    }

    /**
     * Renews at most one {@code lease} RPC at a time within the remaining budget. A {@code false}
     * reply means confirmed revocation and halts immediately; an {@link ExecutionException} (for
     * example, a transient transport error or {@code RETRYABLE} master-switch lookup) retries
     * without extending {@link #grantedAt}; expiry or interruption halts immediately.
     */
    void watch(JobProcessChannel channel) {
        try {
            while (true) {
                TimeUnit.NANOSECONDS.sleep(Math.min(duration / 5, remaining(System.nanoTime())));
                long sent = System.nanoTime();
                long budget = remaining(sent);
                if (budget <= 0) {
                    return;
                }
                try {
                    // Serialization shares a lock with task RPCs. Do not block the watchdog
                    // itself waiting to enqueue a request.
                    if (!CompletableFuture.supplyAsync(() -> channel.<Boolean>request("lease"))
                                    .thenCompose(reply -> reply)
                                    .get(budget, TimeUnit.NANOSECONDS)
                            || !renew(sent, System.nanoTime())) {
                        return;
                    }
                } catch (ExecutionException retryable) {
                    // A transient RPC failure cannot extend the previous grant.
                }
            }
        } catch (InterruptedException | TimeoutException expired) {
            // Fail closed on loss of the watcher or its only outstanding request.
        } finally {
            terminate.run();
        }
    }
}
