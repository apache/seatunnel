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

package org.apache.seatunnel.resource.process.lease;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobProcessLeaseTest {
    @Test
    @Timeout(10)
    void childDiscardsBothKindsOfReplyQueuedAcrossExecutionChanges() {
        long start = System.nanoTime();
        long duration = TimeUnit.SECONDS.toNanos(3);
        JobProcessLease lease = new JobProcessLease(duration, start, () -> {});
        AtomicInteger calls = new AtomicInteger();
        lease.watch(
                () -> {
                    int request = calls.incrementAndGet();
                    if (request <= 2) {
                        lease.executionsChanged();
                    }
                    // A queued grant, a queued revocation, then a current revocation.
                    return CompletableFuture.completedFuture(request == 1);
                });
        assertEquals(3, calls.get());
        assertEquals(duration, lease.remaining(start));
        assertThrows(CancellationException.class, lease::awaitPermission);
    }

    @Test
    void queuedRepliesCannotResurrectAnExpiredWriter() {
        JobProcessLease lease = new JobProcessLease(100, 0, () -> {});
        assertTrue(lease.renew(20, 90));
        assertEquals(30, lease.remaining(90));
        assertFalse(lease.renew(100, 120));
        assertFalse(lease.renew(119, 200));
        assertTrue(lease.remaining(200) < 0);
    }

    @Test
    void staleResponsesNeverExtendEitherDeadline() {
        JobProcessLease lease = new JobProcessLease(100, 300, 0, () -> {});
        assertFalse(lease.renew(99, 100));
        assertFalse(lease.renew(100, 200));
        assertFalse(lease.renew(299, 300));
        assertEquals(-200, lease.remaining(300));
        assertTrue(new JobProcessLease(100, 300, 0, () -> {}).renew(100, 199));
        assertEquals(2000, JobProcessLease.writeMillis(2000));
        assertEquals(5000, JobProcessLease.writeMillis(15000));
    }

    @Test
    @Timeout(10)
    void expiredWriterWaitsForFreshOwnership() throws Exception {
        long duration = TimeUnit.SECONDS.toNanos(2);
        long start = System.nanoTime();
        JobProcessLease lease =
                new JobProcessLease(duration, 4 * duration, start - duration, () -> {});
        CountDownLatch started = new CountDownLatch(1);
        FutureTask<Void> writer =
                new FutureTask<>(
                        () -> {
                            started.countDown();
                            lease.awaitPermission();
                            return null;
                        });
        Thread thread = new Thread(writer);
        thread.start();
        try {
            assertTrue(started.await(2, TimeUnit.SECONDS));
            assertFalse(lease.renew(start - 1, start));
            assertThrows(TimeoutException.class, () -> writer.get(100, TimeUnit.MILLISECONDS));
            long sent = System.nanoTime();
            assertTrue(lease.renew(sent, System.nanoTime()));
            writer.get(2, TimeUnit.SECONDS);
        } finally {
            writer.cancel(true);
            thread.join(2000);
        }
    }

    @Test
    void suspendedWriterCannotOutliveHardDeadlineEvenBeforeWatchdogRuns() {
        AtomicBoolean terminated = new AtomicBoolean();
        JobProcessLease lease =
                new JobProcessLease(100, 300, System.nanoTime() - 300, () -> terminated.set(true));
        assertThrows(CancellationException.class, lease::awaitPermission);
        assertTrue(terminated.get());
        assertThrows(CancellationException.class, lease::awaitPermission);
    }

    @Test
    @Timeout(10)
    void livePipeWithoutWorkerProgressExpires() {
        CompletableFuture<Boolean> stalled = new CompletableFuture<>();
        AtomicBoolean terminated = new AtomicBoolean();
        JobProcessLease lease =
                new JobProcessLease(
                        TimeUnit.SECONDS.toNanos(1), System.nanoTime(), () -> terminated.set(true));
        lease.watch(() -> stalled);
        assertTrue(terminated.get());
        assertTrue(stalled.complete(true));
        assertTrue(lease.remaining(System.nanoTime()) <= 0);
    }

    @Test
    @Timeout(10)
    void losingTheAssignmentRevokesTheWriter() {
        CompletableFuture<Boolean> revoked = new CompletableFuture<>();
        revoked.complete(false);
        AtomicBoolean terminated = new AtomicBoolean();
        JobProcessLease lease =
                new JobProcessLease(
                        TimeUnit.SECONDS.toNanos(3), System.nanoTime(), () -> terminated.set(true));
        lease.watch(() -> revoked);
        assertTrue(terminated.get());
        assertTrue(lease.remaining(System.nanoTime()) > 0);
        assertThrows(CancellationException.class, lease::awaitPermission);
    }
}
