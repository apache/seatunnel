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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DedicatedWorkerWaitQueueTest {

    private final DedicatedWorkerWaitQueue queue = new DedicatedWorkerWaitQueue();

    @AfterEach
    void tearDown() {
        queue.close();
    }

    @Test
    void wakesEveryWaiterOfTheJobWhenAWorkerRegisters() throws Exception {
        CompletableFuture<Void> first = queue.awaitWorker(7, 5000);
        CompletableFuture<Void> second = queue.awaitWorker(7, 5000);
        assertEquals(1, queue.waitingJobs());

        queue.workerAvailable(7);

        first.get(2, TimeUnit.SECONDS);
        second.get(2, TimeUnit.SECONDS);
        assertEquals(0, queue.waitingJobs());
    }

    @Test
    void doesNotWakeWaitersOfAnotherJob() throws Exception {
        CompletableFuture<Void> waiter = queue.awaitWorker(7, 5000);

        queue.workerAvailable(8);
        TimeUnit.MILLISECONDS.sleep(50L);

        assertFalse(waiter.isDone());
        queue.workerAvailable(7);
        waiter.get(2, TimeUnit.SECONDS);
    }

    @Test
    void timesOutWithTheResourceManagerFailureSemantics() {
        CompletableFuture<Void> waiter = queue.awaitWorker(7, 50);

        ExecutionException failure =
                assertThrows(ExecutionException.class, () -> waiter.get(2, TimeUnit.SECONDS));

        assertTrue(failure.getCause() instanceof NoEnoughResourceException);
        assertTrue(failure.getCause().getMessage().contains("within 50 ms"));
        assertEquals(0, queue.waitingJobs());
    }

    @Test
    void failsEveryWaiterWhenTheJobFails() {
        CompletableFuture<Void> first = queue.awaitWorker(7, 5000);
        CompletableFuture<Void> second = queue.awaitWorker(7, 5000);
        CompletableFuture<Void> other = queue.awaitWorker(8, 5000);
        IllegalStateException cause = new IllegalStateException("replacement circuit breaker");

        queue.failJob(7, cause);

        assertSame(cause, failureOf(first));
        assertSame(cause, failureOf(second));
        assertFalse(other.isDone());
        assertEquals(1, queue.waitingJobs());
    }

    @Test
    void closeFailsWaitersAndRejectsNewOnes() {
        CompletableFuture<Void> waiter = queue.awaitWorker(7, 5000);

        queue.close();

        assertTrue(failureOf(waiter) instanceof NoEnoughResourceException);
        CompletableFuture<Void> late = queue.awaitWorker(7, 5000);
        assertTrue(failureOf(late) instanceof NoEnoughResourceException);
    }

    private static Throwable failureOf(CompletableFuture<Void> future) {
        ExecutionException failure =
                assertThrows(ExecutionException.class, () -> future.get(2, TimeUnit.SECONDS));
        return failure.getCause();
    }
}
