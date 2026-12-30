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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * One execution of a pipeline, from startup to cancellation, failure or completion. The coordinator
 * replaces this object on restore. Delayed callbacks retain the original attempt and cannot
 * register, expire or complete a replacement checkpoint with the same ID.
 *
 * <p>The coordinator admits one checkpoint at a time, including while its ID is being allocated.
 * The scheduling lock protects admission and release. Worker RPCs never run under that lock.
 */
@RequiredArgsConstructor
final class CheckpointAttempt {
    private final Object lock;
    private final ExecutorService executor;
    private final ScheduledExecutorService scheduler;
    private final CheckpointConfig config;

    private final CompletableFuture<CheckpointCoordinatorState> result = new CompletableFuture<>();

    private final CompletableFuture<Void> stopped = new CompletableFuture<>();
    @Getter private volatile boolean closed;
    @Getter private volatile PendingCheckpoint savepoint;
    private volatile PendingCheckpoint pending;
    private volatile boolean inFlight;

    /** Callers can observe the outcome but cannot complete or cancel another attempt. */
    PassiveCompletableFuture<CheckpointCoordinatorState> completion() {
        return new PassiveCompletableFuture<>(result);
    }

    /** Publish after cleanup. Completion may synchronously start a replacement attempt. */
    void finish(CheckpointCoordinatorState outcome) {
        result.complete(outcome);
    }

    /** Only the first terminal transition may clean up resources or publish a result. */
    boolean close() {
        synchronized (lock) {
            if (closed) {
                return false;
            }
            closed = true;
            lock.notifyAll();
        }
        stopped.complete(null);
        return true;
    }

    /** The start and notification RPCs may outlive the worker. Stop waiting on cancellation. */
    boolean await(InvocationFuture<?>[] calls) {
        CompletableFuture.anyOf(CompletableFuture.allOf(calls), stopped).join();
        return !closed;
    }

    /** Readers can observe the reservation without contending with the scheduler. */
    boolean hasPending() {
        return inFlight;
    }

    /** Acknowledgements must address the barrier registered by this attempt. */
    PendingCheckpoint pending(long id) {
        PendingCheckpoint active = pending;
        if (closed || active == null || active.getCheckpointId() != id) {
            return null;
        }
        return active;
    }

    /** Reserve the slot before scheduling the asynchronous ID lookup. */
    void reserve() {
        synchronized (lock) {
            if (closed || inFlight) {
                throw new IllegalStateException("Checkpoint attempt is closed or busy");
            }
            inFlight = true;
        }
    }

    /** Attach the barrier only after its ID and, if needed, its durable owner are known. */
    void register(PendingCheckpoint checkpoint) {
        synchronized (lock) {
            if (closed) {
                throw new CancellationException("Checkpoint attempt ended before registration");
            }
            if (!inFlight || pending != null) {
                throw new IllegalStateException("No checkpoint registration is pending");
            }
            pending = checkpoint;
            if (checkpoint.getCheckpointType().isSavepoint()) {
                savepoint = checkpoint;
                lock.notifyAll();
            }
        }
    }

    /** Wake savepoint waiters only after task notifications complete successfully. */
    boolean release(PendingCheckpoint checkpoint) {
        synchronized (lock) {
            if (closed || pending != checkpoint) {
                return false;
            }
            pending = null;
            inFlight = false;
            lock.notifyAll();
        }
        checkpoint.abortCheckpointTimeoutFutureWhenIsCompleted();
        return true;
    }

    /** Detach the original pending entry for monitoring and abort during coordinator cleanup. */
    PendingCheckpoint detach() {
        synchronized (lock) {
            PendingCheckpoint detached = pending;
            pending = null;
            savepoint = null;
            inFlight = false;
            return detached;
        }
    }

    /** An asynchronous creation callback always belongs to the attempt that reserved the slot. */
    void trigger(CompletableFuture<PendingCheckpoint> creation, CheckpointCoordinator coordinator) {
        creation.whenCompleteAsync(
                (checkpoint, failure) -> {
                    if (closed) {
                        return;
                    }
                    if (failure != null) {
                        fail(coordinator, "Cannot register checkpoint", failure);
                        return;
                    }
                    dispatch(coordinator, checkpoint);
                },
                executor);
    }

    /** A local worker can acknowledge immediately, so attach the callback before dispatch. */
    private void dispatch(CheckpointCoordinator coordinator, PendingCheckpoint checkpoint) {
        checkpoint
                .getCompletableFuture()
                .whenCompleteAsync(
                        (completed, error) ->
                                onAcknowledged(coordinator, checkpoint, completed, error),
                        executor);
        try {
            InvocationFuture<?>[] replies = coordinator.dispatchBarrier(checkpoint);
            if (checkpoint.requiresDeliveryConfirmation()) {
                CompletableFuture.allOf(replies)
                        .whenCompleteAsync(
                                (ignored, error) -> {
                                    if (error != null && pending == checkpoint) {
                                        fail(coordinator, "Final barrier rejected", error);
                                    }
                                },
                                executor);
            }
            if (config.isCheckpointEnable() || checkpoint.requiresDeliveryConfirmation()) {
                scheduleTimeout(checkpoint, coordinator);
            }
        } catch (Exception cause) {
            fail(coordinator, "Cannot dispatch checkpoint", cause);
        }
    }

    /** An abort can complete the future with no snapshot or with an exception. */
    private void onAcknowledged(
            CheckpointCoordinator coordinator,
            PendingCheckpoint checkpoint,
            CompletedCheckpoint completed,
            Throwable error) {
        if (closed || pending != checkpoint) {
            return;
        }
        if (error != null) {
            fail(coordinator, "Checkpoint failed", error);
        } else if (completed != null) {
            try {
                coordinator.completePendingCheckpoint(this, checkpoint, completed);
            } catch (Throwable cause) {
                fail(coordinator, "Cannot complete checkpoint", cause);
            }
        }
    }

    /** The timer belongs to the original scheduler and may only expire the same barrier. */
    private void scheduleTimeout(PendingCheckpoint checkpoint, CheckpointCoordinator coordinator) {
        long timeout = config.getCheckpointTimeout();
        if (checkpoint.getCheckpointType().isSchemaChangeAfterCheckpoint()) {
            timeout = config.getSchemaChangeCheckpointTimeout();
        }
        synchronized (lock) {
            if (closed || pending != checkpoint) {
                return;
            }
            checkpoint.setCheckpointTimeOutFuture(
                    scheduler.schedule(
                            () -> {
                                if (pending == checkpoint && !checkpoint.isFullyAcknowledged()) {
                                    coordinator.failAttempt(
                                            this,
                                            "Checkpoint timed out: " + checkpoint.getInfo(),
                                            null,
                                            CheckpointCloseReason.CHECKPOINT_EXPIRED);
                                }
                            },
                            timeout,
                            TimeUnit.MILLISECONDS));
        }
    }

    private void fail(CheckpointCoordinator coordinator, String message, Throwable error) {
        coordinator.failAttempt(
                this, message, error, CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR);
    }
}
