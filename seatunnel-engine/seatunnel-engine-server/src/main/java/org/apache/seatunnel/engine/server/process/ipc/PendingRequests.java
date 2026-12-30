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

package org.apache.seatunnel.engine.server.process.ipc;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.MAX_ORDINARY_PENDING;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.MAX_PENDING;
import static org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel.RESERVED_CONTROL_PENDING;

/**
 * Tracks the physical lifetime of one direction of an IPC channel. A caller timing out or
 * cancelling cannot make an already dispatched operation safe to resend, or release its buffer. The
 * reader claims each response once. The completion worker retires it after delivery.
 */
final class PendingRequests {
    // The physical drain bound is also the entire budget of a single terminal transfer.
    static final long DRAIN_TIMEOUT_MILLIS = TimeUnit.MINUTES.toMillis(1);

    /**
     * One terminal has its own request slot, even when every ordinary and checkpoint slot is in
     * use.
     */
    enum TrafficClass {
        ORDINARY(MAX_ORDINARY_PENDING),
        CHECKPOINT(MAX_PENDING - RESERVED_CONTROL_PENDING),
        LEASE(4),
        CONTROL(2),
        STATUS(1),
        TERMINAL(1),
        NOTICE(0);

        final int limit;

        TrafficClass(int limit) {
            this.limit = limit;
        }
    }

    /** Owns the request slot until the peer returns both the result and the encoded byte credit. */
    static final class Request {
        final long id;
        final String command;
        final TrafficClass trafficClass;
        final CompletableFuture<Object> result = new CompletableFuture<>();
        private final java.util.concurrent.CompletableFuture<Void> deadline =
                new java.util.concurrent.CompletableFuture<>();
        private final java.util.concurrent.CompletableFuture<Void> drained =
                new java.util.concurrent.CompletableFuture<>();
        private Runnable returnBytes;
        private boolean claimed;
        private boolean delivered;
        private int bytes;

        private Request(long id, String command, TrafficClass trafficClass) {
            this.id = id;
            this.command = command;
            this.trafficClass = trafficClass;
        }

        /**
         * An ordinary RPC may time out its caller while the channel continues to drain the original
         * request. A terminal uses only the physical deadline.
         */
        void expireAfter(long timeoutMillis, Executor delivery, Consumer<Throwable> disconnect) {
            deadline.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (!(failure instanceof TimeoutException)) {
                                    return;
                                }
                                watchDrain(DRAIN_TIMEOUT_MILLIS, disconnect);
                                delivery.execute(
                                        () ->
                                                result.completeExceptionally(
                                                        new TimeoutException(
                                                                "Job IPC request timed out: "
                                                                        + command)));
                            });
        }

        /**
         * The watchdog must progress even if an encoder or the reply executor is blocked. A
         * heartbeat from another execution cannot extend this request's lifetime.
         */
        void watchDrain(long timeoutMillis, Consumer<Throwable> disconnect) {
            drained.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure instanceof TimeoutException) {
                                    String message =
                                            "Job IPC did not drain " + command + " request " + id;
                                    CompletableFuture.EXECUTOR.execute(
                                            () -> disconnect.accept(new TimeoutException(message)));
                                }
                            });
        }

        private void release() {
            deadline.complete(null);
            drained.complete(null);
            if (returnBytes != null) {
                returnBytes.run();
                returnBytes = null;
            }
        }
    }

    private final Map<Long, Request> outstanding = new HashMap<>();
    private long nextId;
    // Remember only the last claimed terminal request number. No payload or receipt is cached.
    private long lastTerminalReply;
    private boolean closed;
    private final Map<TrafficClass, Integer> counts = new EnumMap<>(TrafficClass.class);

    /**
     * Only the child reporter calls this method. It can see the previous receipt before the
     * previous byte credit. The active terminal's drain deadline bounds this wait. Its retirement
     * or a channel disconnect wakes the reporter without blocking any handler.
     */
    synchronized Request acquireTerminal() throws InterruptedException {
        while (!closed && count(TrafficClass.TERMINAL) != 0) {
            wait();
        }
        return admit(JobProcessChannel.TERMINAL, TrafficClass.TERMINAL);
    }

    synchronized Request admit(String command, TrafficClass traffic) {
        if (closed || outstanding.size() >= MAX_PENDING || count(traffic) >= traffic.limit) {
            return null;
        }
        // Checkpoints can borrow unused ordinary slots. Neither may borrow reserved control
        // capacity, even if a burst of cancellation or termination is already in flight.
        if ((traffic == TrafficClass.ORDINARY || traffic == TrafficClass.CHECKPOINT)
                && count(TrafficClass.ORDINARY) + count(TrafficClass.CHECKPOINT)
                        >= MAX_PENDING - RESERVED_CONTROL_PENDING) {
            return null;
        }
        counts.put(traffic, count(traffic) + 1);
        Request request = new Request(++nextId, command, traffic);
        outstanding.put(request.id, request);
        return request;
    }

    private int count(TrafficClass traffic) {
        return counts.getOrDefault(traffic, 0);
    }

    synchronized boolean commit(Request request, int bytes, Runnable returnBytes) {
        if (closed || request.result.isDone()) {
            return false;
        }
        request.bytes = bytes;
        request.returnBytes = returnBytes;
        return true;
    }

    synchronized void returnCredit(long id, String kind, int bytes) throws IOException {
        Request request = outstanding.get(id);
        if (request == null || request.returnBytes == null) {
            return;
        }
        if (!request.command.equals(kind) || bytes != request.bytes) {
            throw new IOException("Invalid IPC request credit for request " + id);
        }
        request.returnBytes.run();
        request.returnBytes = null;
        if (request.delivered) {
            retire(request);
        }
    }

    synchronized Request claim(long id) {
        Request request = outstanding.get(id);
        if (request == null || request.claimed || request.bytes == 0) {
            return null;
        }
        request.claimed = true;
        if (request.trafficClass == TrafficClass.TERMINAL) {
            lastTerminalReply = id;
        }
        return request;
    }

    /**
     * A repeated acknowledgement on the ordered pipe may cross retirement of the original slot.
     * Unknown request numbers are still protocol errors.
     */
    synchronized boolean isDuplicateTerminalReply(long id) {
        return id != 0 && id == lastTerminalReply;
    }

    /** Both the response and the credit must arrive. Either may pass a large frame. */
    synchronized void delivered(Request request) {
        request.delivered = true;
        if (request.returnBytes == null) {
            retire(request);
        }
    }

    private synchronized void retire(Request request) {
        if (outstanding.remove(request.id) == null) {
            return;
        }
        request.release();
        counts.put(request.trafficClass, count(request.trafficClass) - 1);
        if (request.trafficClass == TrafficClass.TERMINAL) {
            notifyAll();
        }
    }

    void reject(Request request, Throwable failure) {
        retire(request);
        request.result.completeExceptionally(failure);
    }

    synchronized boolean underPressure() {
        return outstanding.size() >= MAX_PENDING * 3 / 4
                || count(TrafficClass.ORDINARY) >= MAX_ORDINARY_PENDING * 3 / 4;
    }

    synchronized List<Request> close() {
        closed = true;
        notifyAll();
        List<Request> remaining = new ArrayList<>(outstanding.values());
        outstanding.clear();
        counts.clear();
        remaining.forEach(Request::release);
        return remaining;
    }
}
