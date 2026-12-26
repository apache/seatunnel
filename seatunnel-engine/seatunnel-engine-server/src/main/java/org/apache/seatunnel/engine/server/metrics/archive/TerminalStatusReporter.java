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

package org.apache.seatunnel.engine.server.metrics.archive;

import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Bounded, interrupt-isolated shared dispatcher for worker terminal notifications.
 *
 * <p>At most {@code maxPendingItems} notifications are actively retried. Claimed executions can
 * defer one state on their existing claim. Executions without a claim reserve a separate permit
 * before launch because a completed task cannot be rejected or made to wait on its worker thread.
 * Each permit pool bounds outstanding states, including those in the shared state-only overflow.
 */
@Slf4j
public class TerminalStatusReporter {

    /** Functional transport abstraction for sending a terminal notification to the master. */
    @FunctionalInterface
    public interface NotificationSender {

        TaskStatusAckResponse send(
                TaskGroupLocation location,
                TaskExecutionState state,
                boolean stateDelivered,
                boolean sampleDelivered)
                throws Exception;
    }

    /** Default cap on buffered sample payload bytes per worker (16 MiB). */
    public static final long DEFAULT_MAX_PENDING_BYTES = 16L * 1024L * 1024L;

    /** Default cap on concurrent active retry items per worker. */
    public static final int DEFAULT_MAX_PENDING_ITEMS = 4096;

    private static final long DEFAULT_INITIAL_BACKOFF_MS = 200L;
    private static final long DEFAULT_MAX_BACKOFF_MS = 10_000L;

    private final NotificationSender sender;
    private final ScheduledExecutorService scheduler;
    private final long maxPendingBytes;
    private final int maxPendingItems;

    // Claimed deployments acquire a permit only when reporting their terminal state.
    private final Semaphore executionPermits;
    // Unclaimed deployments must hold capacity from admission through state acknowledgement.
    private final Semaphore unclaimedPermits;

    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong pendingSampleBytes = new AtomicLong(0L);
    private final AtomicInteger activeSlotCount = new AtomicInteger(0);
    private final ConcurrentMap<String, PendingNotification> activeNotifications =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, OverflowState> overflowMap = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<String> overflowQueue = new ConcurrentLinkedQueue<>();

    public TerminalStatusReporter(String workerName, NotificationSender sender) {
        this(
                workerName,
                sender,
                DEFAULT_MAX_PENDING_ITEMS,
                DEFAULT_MAX_PENDING_BYTES,
                DEFAULT_INITIAL_BACKOFF_MS,
                DEFAULT_MAX_BACKOFF_MS);
    }

    public TerminalStatusReporter(
            String workerName,
            NotificationSender sender,
            int maxPendingItems,
            long maxPendingBytes,
            long initialBackoffMs,
            long maxBackoffMs) {
        this.sender = sender;
        this.maxPendingItems = Math.max(1, maxPendingItems);
        this.executionPermits = new Semaphore(this.maxPendingItems);
        this.unclaimedPermits = new Semaphore(this.maxPendingItems);
        this.maxPendingBytes = Math.max(1024L, maxPendingBytes);
        this.initialBackoffMs = Math.max(1L, initialBackoffMs);
        this.maxBackoffMs = Math.max(this.initialBackoffMs, maxBackoffMs);
        this.scheduler =
                Executors.newScheduledThreadPool(
                        2, new ReporterThreadFactory(workerName == null ? "worker" : workerName));
    }

    /**
     * Reserves one terminal state before an unclaimed task is initialized. Rejecting at this point
     * leaves the deployment caller responsible for retry and avoids blocking the task executor.
     *
     * @return a one-shot delivery callback for either successful or failed initialization
     * @throws RejectedExecutionException when the unclaimed budget is exhausted
     */
    public Consumer<TaskExecutionState> reserveUnclaimedExecution(TaskGroupLocation location) {
        acquireUnclaimedPermit(location);
        AtomicBoolean submitted = new AtomicBoolean();
        return state -> {
            if (submitted.compareAndSet(false, true)) {
                enqueue(location, state, null, unclaimedPermits::release);
            }
        };
    }

    /**
     * Submits a state without a deployment reservation. The caller retains ownership on rejection.
     *
     * @throws RejectedExecutionException when the caller must retry after capacity becomes
     *     available
     */
    public void submit(
            TaskGroupLocation location, TaskExecutionState state, Runnable onSampleSettled) {
        submit(location, state, onSampleSettled, null);
    }

    /**
     * A saturated reporter defers one state per live execution claim. Enqueue before retrying
     * admission so a concurrent acknowledgement cannot leave the last waiter stranded.
     */
    public void submitClaimed(TaskExecutionState state, WorkerDeploymentClaimRegistry claims) {
        if (tryReserveExecution()) {
            enqueue(state.getTaskGroupLocation(), state, null, () -> settled(claims));
        } else {
            claims.deferState(state);
            drainClaims(claims);
        }
    }

    private void settled(WorkerDeploymentClaimRegistry claims) {
        releaseExecution();
        drainClaims(claims);
    }

    private void drainClaims(WorkerDeploymentClaimRegistry claims) {
        synchronized (claims) {
            while (tryReserveExecution()) {
                TaskExecutionState next = claims.pollDeferredState();
                if (next == null) {
                    releaseExecution();
                    return;
                }
                enqueue(next.getTaskGroupLocation(), next, null, () -> settled(claims));
            }
        }
    }

    /** Reserve a bounded active state notification, independently of sample bytes. */
    public boolean tryReserveExecution() {
        return running.get() && executionPermits.tryAcquire();
    }

    /** Release delivery capacity when the business state settles. */
    public void releaseExecution() {
        executionPermits.release();
    }

    /**
     * Admits direct submissions against the same budget as unclaimed deployments. Only an accepted
     * state owns a permit and a settlement callback.
     *
     * @throws RejectedExecutionException if the caller must retry the submission
     */
    public void submit(
            TaskGroupLocation location,
            TaskExecutionState state,
            Runnable onSampleSettled,
            Runnable onDeliverySettled) {
        if (!running.get() || location == null || state == null) {
            settle(onDeliverySettled);
            return;
        }
        acquireUnclaimedPermit(location);
        enqueue(
                location,
                state,
                onSampleSettled,
                () -> {
                    unclaimedPermits.release();
                    settle(onDeliverySettled);
                });
    }

    private void acquireUnclaimedPermit(TaskGroupLocation location) {
        if (!running.get() || !unclaimedPermits.tryAcquire()) {
            throw new RejectedExecutionException(
                    "No terminal delivery capacity for unclaimed task group " + location);
        }
    }

    // Both admission paths own a state permit before entering the active or overflow queue.
    private void enqueue(
            TaskGroupLocation location,
            TaskExecutionState state,
            Runnable onSampleSettled,
            Runnable onDeliverySettled) {
        if (!running.get() || location == null || state == null) {
            settle(onDeliverySettled);
            return;
        }
        String key = notificationKey(location, state);
        if (activeNotifications.containsKey(key) || overflowMap.containsKey(key)) {
            settle(onDeliverySettled);
            return;
        }

        if (!tryAcquireActiveSlot()) {
            // Active retry queue is full: drop sample payload to respect memory ceiling and queue
            // lightweight state-only obligation until active slots free up.
            TaskExecutionState stateOnly = state.withoutTerminalMetricsSummary();
            OverflowState overflow = new OverflowState(key, location, stateOnly, onDeliverySettled);
            if (overflowMap.putIfAbsent(key, overflow) == null) {
                overflowQueue.offer(key);
                if (onSampleSettled != null) {
                    safeRun(onSampleSettled);
                }
            } else {
                settle(onDeliverySettled);
            }
            drainOverflowIfCapacityAvailable();
            return;
        }

        TaskExecutionState effectiveState = state;
        int reservedBytes = 0;
        boolean sampleDelivered = state.getTerminalMetricsSummary() == null;

        if (!sampleDelivered) {
            int estimated = state.getTerminalMetricsSummary().estimateBytes();
            if (tryReserveSampleBytes(estimated)) {
                reservedBytes = estimated;
            } else {
                log.warn(
                        "Worker terminal sample buffer reached byte budget (bytes={}/{}), "
                                + "prioritizing state delivery for {} and delegating metrics to backup",
                        pendingSampleBytes.get(),
                        maxPendingBytes,
                        location);
                effectiveState = state.withoutTerminalMetricsSummary();
                sampleDelivered = true;
            }
        }

        PendingNotification pending =
                new PendingNotification(
                        key,
                        location,
                        effectiveState,
                        reservedBytes,
                        false,
                        sampleDelivered,
                        onSampleSettled,
                        onDeliverySettled);
        PendingNotification previous = activeNotifications.putIfAbsent(key, pending);
        if (previous != null) {
            releaseReservedBytes(reservedBytes);
            releaseActiveSlot();
            settle(onDeliverySettled);
            return;
        }
        if (sampleDelivered && onSampleSettled != null) {
            safeRun(onSampleSettled);
        }
        try {
            scheduler.execute(() -> attemptDeliver(pending));
        } catch (RuntimeException rejected) {
            if (activeNotifications.remove(key, pending)) {
                releaseReservedBytes(pending.sampleBytes);
                pending.sampleBytes = 0;
                releaseActiveSlot();
                settlePendingState(pending);
            }
            if (running.get()) {
                log.warn(
                        "Failed to enqueue terminal notification for {}: {}",
                        location,
                        rejected.getMessage());
            }
        }
    }

    /** Returns the number of active notifications currently scheduled for delivery/retry. */
    public int getPendingCount() {
        return activeNotifications.size();
    }

    /** Returns the number of lightweight state-only obligations waiting in the overflow buffer. */
    public int getOverflowCount() {
        return overflowMap.size();
    }

    /** Returns the estimated bytes of terminal sample payloads currently retained in memory. */
    public long getPendingSampleBytes() {
        return pendingSampleBytes.get();
    }

    /** Stops the shared reporter executor during worker shutdown. */
    public void shutdown() {
        running.set(false);
        scheduler.shutdownNow();
        activeNotifications.clear();
        overflowMap.clear();
        overflowQueue.clear();
        activeSlotCount.set(0);
        pendingSampleBytes.set(0L);
    }

    private boolean tryReserveSampleBytes(int requested) {
        if (requested <= 0) {
            return true;
        }
        while (true) {
            long current = pendingSampleBytes.get();
            if (current + requested > maxPendingBytes) {
                return false;
            }
            if (pendingSampleBytes.compareAndSet(current, current + requested)) {
                return true;
            }
        }
    }

    private void releaseReservedBytes(int bytes) {
        if (bytes > 0) {
            pendingSampleBytes.addAndGet(-bytes);
        }
    }

    private boolean tryAcquireActiveSlot() {
        while (true) {
            int current = activeSlotCount.get();
            if (current >= maxPendingItems) {
                return false;
            }
            if (activeSlotCount.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    private void releaseActiveSlot() {
        activeSlotCount.decrementAndGet();
    }

    private void drainOverflowIfCapacityAvailable() {
        while (running.get()) {
            String nextKey = overflowQueue.peek();
            if (nextKey == null) {
                return;
            }
            if (!tryAcquireActiveSlot()) {
                return;
            }
            String polledKey = overflowQueue.poll();
            if (polledKey == null) {
                releaseActiveSlot();
                return;
            }
            OverflowState overflow = overflowMap.remove(polledKey);
            if (overflow == null) {
                releaseActiveSlot();
                continue;
            }
            PendingNotification pending =
                    new PendingNotification(
                            overflow.key,
                            overflow.location,
                            overflow.state,
                            0,
                            false,
                            true,
                            null,
                            overflow.onDeliverySettled);
            if (activeNotifications.putIfAbsent(overflow.key, pending) != null) {
                releaseActiveSlot();
                settle(overflow.onDeliverySettled);
                continue;
            }
            try {
                scheduler.execute(() -> attemptDeliver(pending));
            } catch (RuntimeException rejected) {
                if (activeNotifications.remove(overflow.key, pending)) {
                    releaseActiveSlot();
                    settlePendingState(pending);
                }
                return;
            }
        }
    }

    private void attemptDeliver(PendingNotification pending) {
        if (!running.get()) {
            return;
        }
        try {
            TaskExecutionState payload =
                    pending.sampleDelivered
                            ? pending.state.withoutTerminalMetricsSummary()
                            : pending.state;
            TaskStatusAckResponse ack =
                    sender.send(
                            pending.location,
                            payload,
                            pending.stateDelivered,
                            pending.sampleDelivered);
            applyAck(pending, ack);
        } catch (JobNotFoundException e) {
            handleLegacyJobNotFound(pending, e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof JobNotFoundException) {
                handleLegacyJobNotFound(pending, e.getCause());
            } else {
                scheduleRetry(pending, e.getCause() != null ? e.getCause() : e);
            }
        } catch (Throwable t) {
            scheduleRetry(pending, t);
        }
    }

    private void applyAck(PendingNotification pending, TaskStatusAckResponse ack) {
        if (ack == null) {
            pending.stateDelivered = true;
            releaseSample(pending);
            complete(pending);
            return;
        }
        if (!pending.stateDelivered
                && ack.getStateAck() != null
                && ack.getStateAck().isTerminal()) {
            pending.stateDelivered = true;
        }
        if (!pending.sampleDelivered
                && ack.getSampleAck() != null
                && ack.getSampleAck().isTerminal()) {
            if (ack.getSampleAck() == TaskStatusAckResponse.SampleAck.CONFLICT) {
                log.error(
                        "Terminal metrics sample conflict for {} (attemptSeq={}, executionId={}): {}",
                        pending.location,
                        pending.state.getAttemptSeq(),
                        pending.state.getExecutionId(),
                        ack.getDetail());
            }
            releaseSample(pending);
        }
        if (pending.stateDelivered) {
            settlePendingState(pending);
            if (!pending.sampleDelivered && !overflowQueue.isEmpty()) {
                // Use the existing backup fallback to give pending business states a retry slot.
                releaseSample(pending);
            }
        }
        if (pending.stateDelivered && pending.sampleDelivered) {
            complete(pending);
        } else {
            scheduleRetry(pending, null);
        }
    }

    private void handleLegacyJobNotFound(PendingNotification pending, Throwable cause) {
        log.warn(
                "Master reported JobNotFoundException for {} (runId={}), settling legacy state channel",
                pending.location,
                pending.state.getJobRunId(),
                cause);
        pending.stateDelivered = true;
        settlePendingState(pending);
        if (pending.state.getJobRunId() == null || !overflowQueue.isEmpty()) {
            releaseSample(pending);
        }
        if (pending.stateDelivered && pending.sampleDelivered) {
            complete(pending);
        } else {
            scheduleRetry(pending, cause);
        }
    }

    private void releaseSample(PendingNotification pending) {
        if (!pending.sampleDelivered) {
            pending.sampleDelivered = true;
            int bytes = pending.sampleBytes;
            if (bytes > 0) {
                pending.sampleBytes = 0;
                releaseReservedBytes(bytes);
            }
            pending.state = pending.state.withoutTerminalMetricsSummary();
            if (pending.onSampleSettled != null) {
                safeRun(pending.onSampleSettled);
            }
        }
    }

    private void complete(PendingNotification pending) {
        if (activeNotifications.remove(pending.key, pending)) {
            releaseActiveSlot();
            settlePendingState(pending);
            drainOverflowIfCapacityAvailable();
        }
    }

    private void scheduleRetry(PendingNotification pending, Throwable error) {
        if (!running.get()) {
            return;
        }
        int attempt = pending.attempts.incrementAndGet();
        long delayMs = computeBackoffMs(attempt);
        if (error != null) {
            log.warn(
                    "Terminal notification for {} failed on attempt {} (stateDone={}, sampleDone={}), "
                            + "retrying in {} ms: {}",
                    pending.location,
                    attempt,
                    pending.stateDelivered,
                    pending.sampleDelivered,
                    delayMs,
                    error.getMessage());
        }
        try {
            scheduler.schedule(() -> attemptDeliver(pending), delayMs, TimeUnit.MILLISECONDS);
        } catch (RuntimeException ignored) {
            // Shutdown race.
        }
    }

    private long computeBackoffMs(int attempt) {
        long shift = Math.min(attempt - 1, 10);
        long base = Math.min(maxBackoffMs, initialBackoffMs << shift);
        long jitter = base > 4 ? ThreadLocalRandom.current().nextLong(0, base / 4) : 0L;
        return Math.min(maxBackoffMs, base + jitter);
    }

    private static String notificationKey(TaskGroupLocation location, TaskExecutionState state) {
        String run = state.getJobRunId() == null ? "legacy" : state.getJobRunId();
        Long exec = state.getExecutionId();
        return run + ":" + location + ":" + state.getAttemptSeq() + ":" + exec;
    }

    private static void settlePendingState(PendingNotification pending) {
        if (pending.stateSettled.compareAndSet(false, true)) {
            settle(pending.onDeliverySettled);
        }
    }

    private static void settle(Runnable callback) {
        if (callback != null) {
            safeRun(callback);
        }
    }

    private static void safeRun(Runnable callback) {
        try {
            callback.run();
        } catch (Throwable t) {
            log.warn("Terminal sample settlement callback threw exception", t);
        }
    }

    private static final class OverflowState {
        private final String key;
        private final TaskGroupLocation location;
        private final TaskExecutionState state;
        private final Runnable onDeliverySettled;

        private OverflowState(
                String key,
                TaskGroupLocation location,
                TaskExecutionState state,
                Runnable onDeliverySettled) {
            this.key = key;
            this.location = location;
            this.state = state;
            this.onDeliverySettled = onDeliverySettled;
        }
    }

    private static final class PendingNotification {
        private final String key;
        private final TaskGroupLocation location;
        private volatile TaskExecutionState state;
        private volatile int sampleBytes;
        private volatile boolean stateDelivered;
        private volatile boolean sampleDelivered;
        private final Runnable onSampleSettled;
        private final Runnable onDeliverySettled;
        private final AtomicInteger attempts = new AtomicInteger(0);
        private final AtomicBoolean stateSettled = new AtomicBoolean(false);

        private PendingNotification(
                String key,
                TaskGroupLocation location,
                TaskExecutionState state,
                int sampleBytes,
                boolean stateDelivered,
                boolean sampleDelivered,
                Runnable onSampleSettled,
                Runnable onDeliverySettled) {
            this.key = key;
            this.location = location;
            this.state = state;
            this.sampleBytes = sampleBytes;
            this.stateDelivered = stateDelivered;
            this.sampleDelivered = sampleDelivered;
            this.onSampleSettled = onSampleSettled;
            this.onDeliverySettled = onDeliverySettled;
        }
    }

    private static final class ReporterThreadFactory implements ThreadFactory {
        private final String workerName;
        private final AtomicInteger seq = new AtomicInteger(0);

        private ReporterThreadFactory(String workerName) {
            this.workerName = workerName;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread t =
                    new Thread(
                            r,
                            String.format(
                                    "hz.%s.seaTunnel.terminal-status-reporter-%d",
                                    workerName, seq.getAndIncrement()));
            t.setDaemon(true);
            return t;
        }
    }
}
