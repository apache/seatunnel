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

package org.apache.seatunnel.engine.server.process.lease;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OWNED;
import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.RETRYABLE;
import static org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.REVOKED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobProcessLeaseTest {
    @Test
    void lateGrantsCannotRenewAReplacedExecutionOrReopenAWriter() {
        long duration = TimeUnit.SECONDS.toNanos(10);
        ExecutionLeases leases = new ExecutionLeases(duration, 3 * duration);
        var a = new TaskGroupLocation(19L, 1, 1L);
        var b = new TaskGroupLocation(19L, 2, 1L);
        var old = leases.begin(a, 11);
        var sibling = leases.begin(b, 21);
        long sent = System.nanoTime();
        old.apply(false, OWNED, sent, sent);
        sibling.apply(false, OWNED, sent, sent);
        old.awaitPermission();
        var activeCheckpoint = old.checkpoint(5, true);
        leases.finish(a, 11, true);
        old.apply(false, OWNED, sent, System.nanoTime());
        assertThrows(CancellationException.class, old::awaitPermission);
        assertThrows(CancellationException.class, activeCheckpoint::awaitPermission);
        long retained = System.nanoTime();
        old.apply(true, OWNED, retained, retained);
        var callback = old.checkpoint(5, true);
        callback.awaitPermission();
        assertThrows(CancellationException.class, old::awaitPermission);

        var replacement = leases.begin(a, 12);
        long next = System.nanoTime();
        replacement.apply(false, OWNED, next, next);
        leases.finish(a, 11, false);
        old.apply(true, OWNED, retained, System.nanoTime());
        assertThrows(CancellationException.class, callback::awaitPermission);
        replacement.awaitPermission();
        sibling.awaitPermission();
        leases.finish(a, 12, true);
        long revoked = System.nanoTime();
        replacement.apply(true, REVOKED, revoked, revoked);
        replacement.apply(true, OWNED, revoked, revoked);
        assertThrows(
                CancellationException.class, replacement.checkpoint(7, false)::awaitPermission);
        sibling.awaitPermission();
    }

    @Test
    void cleanupDeadlineFollowsTheDeploymentAndStopsBeforeDelivery() {
        JobProcessLease lease = new JobProcessLease(100, 0, () -> {});
        var first =
                new org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture<Void>();
        var second =
                new org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture<Void>();
        long secondNanos = TimeUnit.SECONDS.toNanos(1);
        lease.watchCleanup(first, 0);
        lease.watchCleanup(second, secondNanos);
        first.complete(null);
        lease.watchCleanup(second, 29 * secondNanos);
        assertFalse(lease.cleanupExpired(30 * secondNanos));
        assertTrue(lease.cleanupExpired(31 * secondNanos));
        second.completeExceptionally(new CancellationException());
        assertFalse(lease.cleanupExpired(60 * secondNanos));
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
        JobProcessChannel channel = Mockito.mock(JobProcessChannel.class);
        CompletableFuture<Boolean> stalled = new CompletableFuture<>();
        Mockito.when(channel.<Boolean>request("lease")).thenReturn(stalled);
        AtomicBoolean terminated = new AtomicBoolean();
        JobProcessLease lease =
                new JobProcessLease(
                        TimeUnit.SECONDS.toNanos(1), System.nanoTime(), () -> terminated.set(true));
        lease.watch(channel);
        assertTrue(terminated.get());
        Mockito.verify(channel).request("lease");
        assertTrue(stalled.complete(true));
        assertTrue(lease.remaining(System.nanoTime()) <= 0);
    }

    @Test
    @Timeout(10)
    void losingTheAssignmentRevokesTheWriter() {
        JobProcessChannel channel = Mockito.mock(JobProcessChannel.class);
        CompletableFuture<Boolean> revoked = new CompletableFuture<>();
        revoked.complete(false);
        Mockito.when(channel.<Boolean>request("lease")).thenReturn(revoked);
        AtomicBoolean terminated = new AtomicBoolean();
        JobProcessLease lease =
                new JobProcessLease(
                        TimeUnit.SECONDS.toNanos(3), System.nanoTime(), () -> terminated.set(true));
        lease.watch(channel);
        assertTrue(terminated.get());
        Mockito.verify(channel).request("lease");
        assertTrue(lease.remaining(System.nanoTime()) > 0);
        assertThrows(CancellationException.class, lease::awaitPermission);
    }

    @Test
    @Timeout(10)
    void leaseSurvivesHandlerPoolSaturation() throws Exception {
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        CountDownLatch blocked = new CountDownLatch(32);
        CountDownLatch release = new CountDownLatch(1);
        try (PipedOutputStream childToWorker = new PipedOutputStream();
                PipedInputStream workerIn = new PipedInputStream(childToWorker, 1024 * 1024);
                PipedOutputStream workerToChild = new PipedOutputStream();
                PipedInputStream childIn = new PipedInputStream(workerToChild, 1024 * 1024);
                JobProcessChannel worker =
                        new JobProcessChannel(serializer, workerIn, workerToChild, e -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, childIn, childToWorker, e -> {})) {
            worker.start(
                    (command, data) -> {
                        if ("master".equals(command)) {
                            blocked.countDown();
                            release.await();
                            return "ok";
                        }
                        if ("lease".equals(command)) {
                            return Boolean.TRUE;
                        }
                        throw new IllegalStateException("Unexpected " + command);
                    });
            child.start((command, data) -> null);

            List<CompletableFuture<Object>> inflight = new ArrayList<>();
            for (int i = 0; i < 32; i++) {
                inflight.add(child.request("master"));
            }
            assertTrue(blocked.await(5, TimeUnit.SECONDS));
            assertTrue(child.<Boolean>request("lease").get(3, TimeUnit.SECONDS));
            release.countDown();
            for (CompletableFuture<Object> request : inflight) {
                assertEquals("ok", request.get(3, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    @Timeout(10)
    void retryableRecoverySurvivesShortWindowAndHaltsPastDeadline() throws Exception {
        // Case 1: RETRYABLE errors shorter than the lease window allow survival without renewal
        // until master restoration finishes, then renew normally.
        JobProcessChannel recoveringChannel = Mockito.mock(JobProcessChannel.class);
        long shortStart = System.nanoTime();
        long leaseNanos = TimeUnit.MILLISECONDS.toNanos(1000);
        CountDownLatch survivedPastInitialGrant = new CountDownLatch(1);
        AtomicBoolean shortTerminated = new AtomicBoolean();
        Mockito.when(recoveringChannel.<Boolean>request("lease"))
                .thenAnswer(
                        call -> {
                            long elapsedMs =
                                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - shortStart);
                            CompletableFuture<Boolean> reply = new CompletableFuture<>();
                            if (elapsedMs < 400) {
                                reply.completeExceptionally(
                                        new IllegalStateException("master restore in progress"));
                            } else {
                                if (elapsedMs >= 1200) {
                                    survivedPastInitialGrant.countDown();
                                }
                                reply.complete(true);
                            }
                            return reply;
                        });
        JobProcessLease shortLease =
                new JobProcessLease(leaseNanos, shortStart, () -> shortTerminated.set(true));
        Thread watcher = new Thread(() -> shortLease.watch(recoveringChannel));
        watcher.start();
        try {
            assertTrue(survivedPastInitialGrant.await(5, TimeUnit.SECONDS));
            assertFalse(shortTerminated.get());
        } finally {
            watcher.interrupt();
            watcher.join(3000);
        }

        // Case 2: Continuous RETRYABLE errors never extend the lease and halt at deadline.
        JobProcessChannel stuckChannel = Mockito.mock(JobProcessChannel.class);
        Mockito.when(stuckChannel.<Boolean>request("lease"))
                .thenAnswer(
                        call -> {
                            CompletableFuture<Boolean> reply = new CompletableFuture<>();
                            reply.completeExceptionally(
                                    new IllegalStateException("master restore still stuck"));
                            return reply;
                        });
        AtomicBoolean stuckTerminated = new AtomicBoolean();
        long stuckStart = System.nanoTime();
        JobProcessLease stuckLease =
                new JobProcessLease(
                        TimeUnit.MILLISECONDS.toNanos(500),
                        stuckStart,
                        () -> stuckTerminated.set(true));
        stuckLease.watch(stuckChannel);
        assertTrue(stuckTerminated.get());
        assertTrue(stuckLease.remaining(System.nanoTime()) <= 0);
    }

    @Test
    void delayedFirstCallbackGrantDoesNotReviveExpiredOrRevokedGrants() {
        long duration = TimeUnit.SECONDS.toNanos(5);
        long limit = 3 * duration;
        var leases = new ExecutionLeases(duration, limit);
        var group = new TaskGroupLocation(21L, 1, 1L);
        var permission = leases.begin(group, 11);
        long start = System.nanoTime();
        permission.apply(false, OWNED, start, start);
        leases.finish(group, 11, true);
        var callback = permission.checkpoint(42, true);
        long afterDelay = System.nanoTime() + limit;
        permission.apply(true, RETRYABLE, afterDelay, afterDelay);
        assertThrows(CancellationException.class, permission::awaitPermission);
        permission.apply(true, OWNED, afterDelay, afterDelay);
        callback.awaitPermission();
        long expired = afterDelay + limit;
        permission.apply(true, RETRYABLE, expired, expired);
        permission.apply(true, OWNED, expired, expired);
        assertThrows(CancellationException.class, callback::awaitPermission);
    }
}
