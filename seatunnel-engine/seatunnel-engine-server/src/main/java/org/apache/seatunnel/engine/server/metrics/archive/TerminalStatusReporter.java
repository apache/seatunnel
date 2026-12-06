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
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded, interrupt-isolated shared dispatcher for worker terminal notifications.
 *
 * <p>Replaces unbounded sleep loops on task execution threads: runs on dedicated daemon threads so
 * task cancellation interrupts never tear down shared Hazelcast connections, enforces item and
 * payload byte budgets, prioritizes state delivery, retries only the unacknowledged channel (state
 * or sample) with exponential backoff plus jitter, and releases sample payloads as soon as the
 * sample channel reaches a terminal acknowledgement.
 */
@Slf4j
public class TerminalStatusReporter {

    /**
     * Functional transport abstraction for sending a terminal notification to the active master.
     */
    @FunctionalInterface
    public interface NotificationSender {

        /**
         * Sends a terminal notification carrying only the still-pending channels.
         *
         * @param location task group location
         * @param state terminal execution state (with sample cleared once sample channel is done)
         * @param stateDelivered whether state channel is already acknowledged
         * @param sampleDelivered whether sample channel is already acknowledged
         * @return dual-channel acknowledgement, or {@code null} for legacy master responses
         * @throws Exception when transport fails or master is temporarily unreachable
         */
        TaskStatusAckResponse send(
                TaskGroupLocation location,
                TaskExecutionState state,
                boolean stateDelivered,
                boolean sampleDelivered)
                throws Exception;
    }

    /** Default cap on buffered sample payload bytes per worker (16 MiB). */
    public static final long DEFAULT_MAX_PENDING_BYTES = 16L * 1024L * 1024L;

    /** Default cap on concurrent pending notifications per worker. */
    public static final int DEFAULT_MAX_PENDING_ITEMS = 4096;

    private static final long DEFAULT_INITIAL_BACKOFF_MS = 200L;
    private static final long DEFAULT_MAX_BACKOFF_MS = 10_000L;

    private final NotificationSender sender;
    private final ScheduledExecutorService scheduler;
    private final long maxPendingBytes;
    private final int maxPendingItems;
    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong pendingSampleBytes = new AtomicLong(0L);
    private final ConcurrentMap<String, PendingNotification> pendingNotifications =
            new ConcurrentHashMap<>();

    /**
     * Creates a terminal status reporter with default queue and memory budgets.
     *
     * @param workerName identifier included in daemon thread names
     * @param sender transport delegate invoking {@code NotifyTaskStatusOperation}
     */
    public TerminalStatusReporter(String workerName, NotificationSender sender) {
        this(
                workerName,
                sender,
                DEFAULT_MAX_PENDING_ITEMS,
                DEFAULT_MAX_PENDING_BYTES,
                DEFAULT_INITIAL_BACKOFF_MS,
                DEFAULT_MAX_BACKOFF_MS);
    }

    /**
     * Creates a terminal status reporter with explicit bounds and retry backoff parameters.
     *
     * @param workerName identifier included in daemon thread names
     * @param sender transport delegate
     * @param maxPendingItems soft queue ceiling for pending entries
     * @param maxPendingBytes byte budget for retaining sample payloads in memory
     * @param initialBackoffMs initial retry delay in milliseconds
     * @param maxBackoffMs maximum retry delay in milliseconds
     */
    public TerminalStatusReporter(
            String workerName,
            NotificationSender sender,
            int maxPendingItems,
            long maxPendingBytes,
            long initialBackoffMs,
            long maxBackoffMs) {
        this.sender = sender;
        this.maxPendingItems = Math.max(1, maxPendingItems);
        this.maxPendingBytes = Math.max(1024L, maxPendingBytes);
        this.initialBackoffMs = Math.max(1L, initialBackoffMs);
        this.maxBackoffMs = Math.max(this.initialBackoffMs, maxBackoffMs);
        this.scheduler =
                Executors.newScheduledThreadPool(
                        2, new ReporterThreadFactory(workerName == null ? "worker" : workerName));
    }

    /**
     * Enqueues a terminal state (and optional metrics summary) for non-blocking delivery.
     *
     * <p>Always preserves the state delivery obligation even when the sample byte budget is
     * saturated. If sample payload bytes exceed the configured budget, the sample payload is
     * dropped locally (relying on coordinator backup fallback) while state delivery proceeds
     * immediately.
     *
     * @param location task group location
     * @param state terminal execution state
     * @param onSampleSettled optional callback run once the sample channel reaches a terminal ACK
     */
    public void submit(
            TaskGroupLocation location, TaskExecutionState state, Runnable onSampleSettled) {
        if (!running.get()) {
            return;
        }
        String key = notificationKey(location, state);
        TaskExecutionState effectiveState = state;
        int sampleBytes = 0;
        boolean sampleDelivered = state.getTerminalMetricsSummary() == null;

        if (!sampleDelivered) {
            int estimated = state.getTerminalMetricsSummary().estimateBytes();
            if (pendingNotifications.size() >= maxPendingItems
                    || pendingSampleBytes.get() + estimated > maxPendingBytes) {
                log.warn(
                        "Worker terminal sample buffer reached budget (items={}/{}, bytes={}/{}), "
                                + "prioritizing state delivery for {} and delegating metrics to backup",
                        pendingNotifications.size(),
                        maxPendingItems,
                        pendingSampleBytes.get(),
                        maxPendingBytes,
                        location);
                effectiveState = state.withoutTerminalMetricsSummary();
                sampleDelivered = true;
            } else {
                sampleBytes = estimated;
                pendingSampleBytes.addAndGet(sampleBytes);
            }
        }

        PendingNotification pending =
                new PendingNotification(
                        key,
                        location,
                        effectiveState,
                        sampleBytes,
                        false,
                        sampleDelivered,
                        onSampleSettled);
        PendingNotification previous = pendingNotifications.putIfAbsent(key, pending);
        if (previous != null) {
            if (sampleBytes > 0) {
                pendingSampleBytes.addAndGet(-sampleBytes);
            }
            return;
        }
        if (sampleDelivered && onSampleSettled != null) {
            safeRun(onSampleSettled);
        }
        try {
            scheduler.execute(() -> attemptDeliver(pending));
        } catch (RuntimeException rejected) {
            pendingNotifications.remove(key, pending);
            if (sampleBytes > 0) {
                pendingSampleBytes.addAndGet(-sampleBytes);
            }
            if (running.get()) {
                log.warn(
                        "Failed to enqueue terminal notification for {}: {}",
                        location,
                        rejected.getMessage());
            }
        }
    }

    /**
     * Returns the number of terminal notifications still awaiting at least one acknowledgement.
     *
     * @return pending notification count
     */
    public int getPendingCount() {
        return pendingNotifications.size();
    }

    /**
     * Returns the estimated bytes of terminal sample payloads currently retained in memory.
     *
     * @return retained sample bytes
     */
    public long getPendingSampleBytes() {
        return pendingSampleBytes.get();
    }

    /** Stops the shared reporter executor during worker shutdown. */
    public void shutdown() {
        running.set(false);
        scheduler.shutdownNow();
        pendingNotifications.clear();
        pendingSampleBytes.set(0L);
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
            // Backward compatibility when talking to a legacy responder that returns void/null.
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
            if (ack.getSampleAck() == TaskStatusSampleAck.CONFLICT) {
                log.error(
                        "Terminal metrics sample conflict for {} (attemptSeq={}, executionId={}): {}",
                        pending.location,
                        pending.state.getAttemptSeq(),
                        pending.state.getExecutionId(),
                        ack.getDetail());
            }
            releaseSample(pending);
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
        if (pending.state.getJobRunId() == null) {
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
                pendingSampleBytes.addAndGet(-bytes);
            }
            pending.state = pending.state.withoutTerminalMetricsSummary();
            if (pending.onSampleSettled != null) {
                safeRun(pending.onSampleSettled);
            }
        }
    }

    private void complete(PendingNotification pending) {
        pendingNotifications.remove(pending.key, pending);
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
        } catch (RuntimeException rejected) {
            if (running.get()) {
                log.warn("Failed to schedule terminal notification retry for {}", pending.location);
            }
        }
    }

    private long computeBackoffMs(int attempt) {
        int shift = Math.min(attempt - 1, 10);
        long base = Math.min(maxBackoffMs, initialBackoffMs << shift);
        long jitter =
                base > 1L ? ThreadLocalRandom.current().nextLong(0L, Math.max(1L, base / 4)) : 0L;
        return Math.min(maxBackoffMs, base + jitter);
    }

    private void safeRun(Runnable runnable) {
        try {
            runnable.run();
        } catch (Throwable t) {
            log.warn("Post-sample callback threw exception", t);
        }
    }

    private static String notificationKey(TaskGroupLocation location, TaskExecutionState state) {
        return String.valueOf(state.getJobRunId())
                + "|"
                + location
                + "|"
                + state.getAttemptSeq()
                + "|"
                + state.getExecutionId();
    }

    private static final class PendingNotification {
        private final String key;
        private final TaskGroupLocation location;
        private volatile TaskExecutionState state;
        private volatile int sampleBytes;
        private volatile boolean stateDelivered;
        private volatile boolean sampleDelivered;
        private final Runnable onSampleSettled;
        private final AtomicInteger attempts = new AtomicInteger(0);

        private PendingNotification(
                String key,
                TaskGroupLocation location,
                TaskExecutionState state,
                int sampleBytes,
                boolean stateDelivered,
                boolean sampleDelivered,
                Runnable onSampleSettled) {
            this.key = key;
            this.location = location;
            this.state = state;
            this.sampleBytes = sampleBytes;
            this.stateDelivered = stateDelivered;
            this.sampleDelivered = sampleDelivered;
            this.onSampleSettled = onSampleSettled;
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
            Thread thread =
                    new Thread(
                            r,
                            "hz."
                                    + workerName
                                    + ".seaTunnel.terminal-status-reporter-"
                                    + seq.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        }
    }
}
