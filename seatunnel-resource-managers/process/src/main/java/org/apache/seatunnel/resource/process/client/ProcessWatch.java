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

package org.apache.seatunnel.resource.process.client;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Watches the child handles owned by one worker. OS exit is the authoritative termination event. A
 * missing IPC lease triggers termination even when the operating system still reports a live JVM.
 */
@Slf4j
public final class ProcessWatch implements AutoCloseable {
    private final ResourceEventHandler<TaskExecutorProcess> events;
    private final ScheduledExecutorService executor;
    private final ScheduledFuture<?> leaseCheck;

    /**
     * Processes whose OS exit has not yet been observed. An intentional release suppresses failure
     * reports but remains visible to the shutdown drain until exit.
     */
    private final Set<TaskExecutorProcess> workers = new HashSet<>();

    private boolean closed;

    /**
     * Observe OS exit from launch onwards, including a failed bootstrap before registration. A
     * failed callback is not an exit. Keep the slot reservation until termination is confirmed.
     */
    static CompletableFuture<Void> observeExit(Process process) {
        CompletableFuture<Void> exit = new CompletableFuture<>();
        Runnable poll = () -> checkExit(process, exit);
        Runnable useHandle = () -> observe(() -> process.toHandle().onExit(), exit, poll);
        observe(process::onExit, exit, useHandle);
        return exit;
    }

    /** Registration can fail immediately or the OS can fail to deliver the exit event. */
    private static void observe(
            Supplier<CompletionStage<?>> register,
            CompletableFuture<Void> exit,
            Runnable fallback) {
        CompletionStage<?> event;
        try {
            event = register.get();
        } catch (RuntimeException failure) {
            log.warn("Cannot register executor exit callback", failure);
            fallback.run();
            return;
        }
        event.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) {
                        exit.complete(null);
                    } else {
                        log.warn("Executor exit callback failed", failure);
                        fallback.run();
                    }
                });
    }

    /** Use the shared timer only when both OS callbacks are unavailable. */
    private static void checkExit(Process process, CompletableFuture<Void> exit) {
        if (!process.isAlive()) {
            exit.complete(null);
            return;
        }
        CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS)
                .execute(() -> checkExit(process, exit));
    }

    /**
     * Schedules lease checks on the manager's event executor.
     *
     * @param events target for unexpected exits and observation failures
     * @param executor manager-owned executor that serializes resource events
     */
    public ProcessWatch(
            ResourceEventHandler<TaskExecutorProcess> events, ScheduledExecutorService executor) {
        this.events = events;
        this.executor = executor;
        this.leaseCheck =
                executor.scheduleWithFixedDelay(this::checkLeases, 5, 5, TimeUnit.SECONDS);
    }

    /**
     * Arms exit observation before the allocation future is published.
     *
     * @param worker process whose exact OS handle identifies this launch
     * @throws IllegalStateException if shutdown has closed the watch
     */
    public synchronized void register(TaskExecutorProcess worker) {
        if (closed) {
            throw new IllegalStateException("Process watch is closed");
        }
        workers.add(worker);
        worker.getTerminated().whenComplete((ignored, failure) -> onExit(worker, failure));
    }

    /**
     * Drops the observed handle once and closes its channel. The event thread rechecks intentional
     * release so shutdown cannot race a queued termination notification.
     */
    private void onExit(TaskExecutorProcess worker, Throwable failure) {
        synchronized (this) {
            if (failure != null) {
                watchFailed(failure);
                return;
            }
            if (!workers.remove(worker)) {
                return;
            }
            if (!closed && !worker.isReleased()) {
                String reason = worker.exitDiagnostics();
                executor.execute(
                        () -> {
                            synchronized (this) {
                                if (closed || worker.isReleased()) {
                                    return;
                                }
                            }
                            events.onWorkerTerminated(worker, reason);
                        });
            }
        }
        worker.getChannel().close();
    }

    /** Checks a snapshot so terminating an expired child never holds the watch monitor. */
    private void checkLeases() {
        try {
            long now = System.nanoTime();
            for (TaskExecutorProcess worker : snapshot()) {
                worker.checkLease(now);
            }
        } catch (RuntimeException failure) {
            watchFailed(failure);
        }
    }

    /** Disables further notifications and reports one observation failure to the manager. */
    private synchronized void watchFailed(Throwable failure) {
        if (!closed) {
            log.warn("Process watch failed", failure);
            close();
            executor.execute(() -> events.onError(failure));
        }
    }

    /** Copies the handles still owned by the watch for lease checks and shutdown. */
    public synchronized List<TaskExecutorProcess> snapshot() {
        return new ArrayList<>(workers);
    }

    /**
     * Stops lease checks and suppresses callbacks. The driver retains responsibility for stopping
     * the remaining processes.
     */
    @Override
    public synchronized void close() {
        closed = true;
        leaseCheck.cancel(false);
    }
}
