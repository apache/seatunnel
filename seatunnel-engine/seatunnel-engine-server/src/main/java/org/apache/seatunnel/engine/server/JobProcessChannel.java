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

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.exception.JobProcessBusyException;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.ObjectDataOutputStream;
import com.hazelcast.nio.ObjectDataInput;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Bidirectional RPC with independent request IDs in each direction. Only the owning worker holds
 * the write end of the child's input pipe.
 */
final class JobProcessChannel implements AutoCloseable {
    static final int MAX_FRAME = 64 * 1024 * 1024;
    static final int MAX_ORDINARY_BYTES = 32 * 1024 * 1024;
    static final int MAX_CHECKPOINT_BYTES = MAX_FRAME;
    static final int MAX_PRIORITY_BYTES = MAX_FRAME;
    private static final int MAX_INBOUND_BYTES =
            MAX_ORDINARY_BYTES + MAX_CHECKPOINT_BYTES + MAX_PRIORITY_BYTES;
    private static final long CHECKPOINT_BYTE_WAIT_MILLIS = 5_000L;
    static final String CHECKPOINT_CALLBACK = "checkpoint-callback";
    static final String CHECKPOINT_MASTER = "checkpoint-master";
    static final int MAX_PENDING = 256;
    static final int RESERVED_CONTROL_PENDING = 8;
    static final int RESERVED_CHECKPOINT_PENDING = 64;
    static final int MAX_ORDINARY_PENDING =
            MAX_PENDING - RESERVED_CONTROL_PENDING - RESERVED_CHECKPOINT_PENDING;
    private static final String RESPONSE = "response";
    private static final String FAILURE = "failure";
    private static final String BUSY = "busy";

    private enum TrafficClass {
        ORDINARY,
        CHECKPOINT,
        CONTROL
    }

    private static final class PendingRequest {
        private final CompletableFuture<Object> future;
        private final TrafficClass trafficClass;

        PendingRequest(CompletableFuture<Object> future, TrafficClass trafficClass) {
            this.future = future;
            this.trafficClass = trafficClass;
        }
    }

    private final InternalSerializationService serializer;
    private final SupplierWithException<InputStream, IOException> openInput;
    private final DataOutputStream output;
    private final Consumer<Throwable> disconnected;
    private final AtomicBoolean closed = new AtomicBoolean();
    // Separate outbound byte pools prevent saturated ordinary traffic from starving multi-MiB
    // checkpoint acknowledgements, control commands, leases, or peer replies.
    private final Semaphore ordinaryOutboundBytes = new Semaphore(MAX_ORDINARY_BYTES);
    private final Semaphore checkpointOutboundBytes = new Semaphore(MAX_CHECKPOINT_BYTES);
    private final Semaphore priorityOutboundBytes = new Semaphore(MAX_PRIORITY_BYTES);
    private final Semaphore inboundBytes = new Semaphore(MAX_INBOUND_BYTES);
    private final AtomicLong sequence = new AtomicLong();
    private final Map<Long, PendingRequest> pending = new ConcurrentHashMap<>();
    private int ordinaryPending;
    private int checkpointPending;

    // Task callbacks can synchronously invoke the peer. Keep both the reader and writer
    // independent of handlers so a nested checkpoint or split callback can make progress.
    private final ThreadPoolExecutor handlers =
            new ThreadPoolExecutor(
                    0,
                    32,
                    30,
                    TimeUnit.SECONDS,
                    new SynchronousQueue<>(),
                    r -> daemon(r, "job-ipc-handler"));
    // Checkpoint completion fans out to every task. Queue the burst separately so callbacks
    // can still make nested task RPCs and never have to replay a potentially committed write.
    private final ThreadPoolExecutor checkpoints =
            new ThreadPoolExecutor(
                    16,
                    16,
                    30,
                    TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(MAX_PENDING),
                    r -> daemon(r, "job-ipc-checkpoint"));
    // Cancellation and terminal reports must still make progress during a burst of task RPCs.
    private final ThreadPoolExecutor control =
            new ThreadPoolExecutor(
                    1,
                    1,
                    0,
                    TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(MAX_PENDING),
                    r -> daemon(r, "job-ipc-control"));
    // Keep lease renewals isolated from both blocking task RPCs and slow control commands so
    // saturating either pool cannot falsely expire a healthy job JVM.
    private final ThreadPoolExecutor lease =
            new ThreadPoolExecutor(
                    1,
                    1,
                    0,
                    TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(4),
                    r -> daemon(r, "job-ipc-lease"));
    private final ThreadPoolExecutor writer =
            new ThreadPoolExecutor(
                    1,
                    1,
                    0,
                    TimeUnit.SECONDS,
                    // Each endpoint can have MAX_PENDING requests in flight. This writer
                    // carries both our requests and one reply per peer request.
                    new ArrayBlockingQueue<>(2 * MAX_PENDING),
                    r -> daemon(r, "job-ipc-writer"));

    JobProcessChannel(
            InternalSerializationService serializer,
            InputStream input,
            OutputStream output,
            Consumer<Throwable> disconnected) {
        this(serializer, () -> input, output, disconnected);
    }

    JobProcessChannel(
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> openInput,
            OutputStream output,
            Consumer<Throwable> disconnected) {
        checkpoints.allowCoreThreadTimeOut(true);
        this.serializer = serializer;
        this.openInput = openInput;
        this.output = new DataOutputStream(output);
        this.disconnected = disconnected;
    }

    /** A handler returns a single response or throws to fail the corresponding invocation. */
    interface Handler {
        Object handle(String command, ObjectDataInput data) throws Exception;
    }

    void start(Handler handler) {
        daemon(() -> readLoop(handler), "job-ipc-reader").start();
    }

    private ThreadPoolExecutor handlersFor(String command) {
        if (isCheckpoint(command)) {
            return checkpoints;
        }
        return isLease(command) ? lease : (isControl(command) ? control : handlers);
    }

    private static boolean isCheckpoint(String command) {
        return CHECKPOINT_CALLBACK.equals(command) || CHECKPOINT_MASTER.equals(command);
    }

    private static boolean isControl(String command) {
        return "cancel".equals(command) || "status".equals(command) || "shutdown".equals(command);
    }

    private static boolean isLease(String command) {
        return "lease".equals(command);
    }

    private static TrafficClass trafficClassFor(String command) {
        if (isControl(command) || isLease(command)) {
            return TrafficClass.CONTROL;
        }
        if (isCheckpoint(command)) {
            return TrafficClass.CHECKPOINT;
        }
        return TrafficClass.ORDINARY;
    }

    private boolean canAdmitLocked(TrafficClass trafficClass) {
        int total = pending.size();
        if (total >= MAX_PENDING) {
            return false;
        }
        switch (trafficClass) {
            case CONTROL:
                return true;
            case CHECKPOINT:
                // Guarantee RESERVED_CHECKPOINT_PENDING slots even when ordinary and control
                // budgets are full, while allowing checkpoint bursts up to
                // MAX_PENDING - RESERVED_CONTROL_PENDING when ordinary traffic is idle.
                return checkpointPending < RESERVED_CHECKPOINT_PENDING
                        || total < MAX_PENDING - RESERVED_CONTROL_PENDING;
            default:
                return ordinaryPending < MAX_ORDINARY_PENDING
                        && total < MAX_PENDING - RESERVED_CONTROL_PENDING;
        }
    }

    private void releasePending(long id) {
        synchronized (pending) {
            PendingRequest removed = pending.remove(id);
            if (removed == null) {
                return;
            }
            if (removed.trafficClass == TrafficClass.ORDINARY) {
                ordinaryPending--;
            } else if (removed.trafficClass == TrafficClass.CHECKPOINT) {
                checkpointPending--;
            }
        }
    }

    /** An ambiguous timeout fences the whole job process to prevent a late, untracked deploy. */
    <T> CompletableFuture<T> request(String command, Object... args) {
        long id = sequence.incrementAndGet();
        CompletableFuture<Object> future = new CompletableFuture<>();
        TrafficClass trafficClass = trafficClassFor(command);
        // The process cap bounds the worker-wide number of channels. Enforce per-class
        // admission before installing the timeout so saturated ordinary traffic cannot consume
        // reserved checkpoint or control/lease capacity or create unbounded timeout tasks.
        synchronized (pending) {
            if (closed.get() || !canAdmitLocked(trafficClass)) {
                future.completeExceptionally(
                        new IOException("Job channel closed or overloaded: " + command));
                return (CompletableFuture<T>) (CompletableFuture<?>) future;
            }
            pending.put(id, new PendingRequest(future, trafficClass));
            if (trafficClass == TrafficClass.ORDINARY) {
                ordinaryPending++;
            } else if (trafficClass == TrafficClass.CHECKPOINT) {
                checkpointPending++;
            }
        }
        future.orTimeout(60, TimeUnit.SECONDS)
                .whenComplete(
                        (result, error) -> {
                            releasePending(id);
                            if (error instanceof TimeoutException) {
                                fail(error);
                            }
                        });
        if (closed.get()) {
            future.completeExceptionally(
                    new IOException("Job channel closed or overloaded: " + command));
        } else {
            sendRequest(id, command, trafficClass, future, args);
        }
        return (CompletableFuture<T>) (CompletableFuture<?>) future;
    }

    /**
     * Preserve headroom for checkpoint replies, cancellation and lease traffic. This observation
     * only affects new slot grants, never a message already in progress.
     */
    boolean underPressure() {
        int total;
        int ordinary;
        synchronized (pending) {
            total = pending.size();
            ordinary = ordinaryPending;
        }
        return total >= MAX_PENDING * 3 / 4
                || ordinary >= MAX_ORDINARY_PENDING * 3 / 4
                || ordinaryOutboundBytes.availablePermits() < MAX_ORDINARY_BYTES / 4
                || checkpointOutboundBytes.availablePermits() < MAX_CHECKPOINT_BYTES / 4
                || priorityOutboundBytes.availablePermits() < MAX_PRIORITY_BYTES / 4
                || inboundBytes.availablePermits() < MAX_FRAME / 4;
    }

    @Override
    public void close() {
        fail(new IOException("Job channel closed"));
    }

    private static Thread daemon(Runnable action, String name) {
        Thread thread = new Thread(action, name);
        thread.setDaemon(true);
        return thread;
    }

    /** Enforce the byte budget before growing a frame, including a single large checkpoint. */
    static final class Frame extends ByteArrayOutputStream {
        private final int limit;

        Frame(int limit) {
            this.limit = limit;
        }

        @Override
        public synchronized void write(int value) {
            reserve(1);
            super.write(value);
        }

        @Override
        public synchronized void write(byte[] bytes, int offset, int length) {
            reserve(length);
            super.write(bytes, offset, length);
        }

        private void reserve(int additional) {
            if (additional > limit - count) {
                throw new IllegalStateException("Job IPC outbound byte limit exceeded");
            }
        }
    }

    private Semaphore outboundBudgetFor(TrafficClass trafficClass) {
        switch (trafficClass) {
            case CHECKPOINT:
                return checkpointOutboundBytes;
            case CONTROL:
                return priorityOutboundBytes;
            default:
                return ordinaryOutboundBytes;
        }
    }

    private static int maxFrameBytesFor(TrafficClass trafficClass) {
        switch (trafficClass) {
            case CHECKPOINT:
                return MAX_CHECKPOINT_BYTES;
            case CONTROL:
                return MAX_PRIORITY_BYTES;
            default:
                return MAX_ORDINARY_BYTES;
        }
    }

    private Frame serializeFrame(long id, String command, int limit, Object... args)
            throws IOException {
        Frame frame = new Frame(limit);
        try (ObjectDataOutputStream data = new ObjectDataOutputStream(frame, serializer)) {
            data.writeLong(id);
            data.writeString(command);
            for (Object arg : args) {
                data.writeObject(arg);
            }
        }
        return frame;
    }

    private boolean acquireCheckpointBytes(int bytes) throws InterruptedException {
        if (checkpointOutboundBytes.tryAcquire(bytes)) {
            return true;
        }
        long deadline =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CHECKPOINT_BYTE_WAIT_MILLIS);
        while (!closed.get()) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                return false;
            }
            if (checkpointOutboundBytes.tryAcquire(
                    bytes, Math.min(100L, remainingMs), TimeUnit.MILLISECONDS)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Serialize and enqueue an outbound request using its traffic class's independent byte pool.
     * Serialization runs outside any channel-wide lock so large payloads never stall lease or reply
     * traffic. Exceeding a class's byte budget fails only that request while keeping the channel
     * open.
     */
    private void sendRequest(
            long id,
            String command,
            TrafficClass trafficClass,
            CompletableFuture<Object> future,
            Object... args) {
        Semaphore budget = outboundBudgetFor(trafficClass);
        int maxBytes = maxFrameBytesFor(trafficClass);
        Frame frame;
        try {
            frame = serializeFrame(id, command, maxBytes, args);
        } catch (IllegalStateException oversized) {
            future.completeExceptionally(
                    new IOException(
                            "Job IPC frame exceeds " + maxBytes + "-byte limit: " + command,
                            oversized));
            return;
        } catch (Exception e) {
            future.completeExceptionally(
                    new IOException("Failed to serialize job IPC request: " + command, e));
            return;
        }
        int size = frame.size();
        boolean acquired;
        if (trafficClass == TrafficClass.CHECKPOINT) {
            try {
                acquired = acquireCheckpointBytes(size);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                future.completeExceptionally(
                        new IOException(
                                "Interrupted waiting for checkpoint byte budget: " + command,
                                interrupted));
                return;
            }
        } else {
            acquired = budget.tryAcquire(size);
        }
        if (!acquired || closed.get()) {
            if (acquired) {
                budget.release(size);
            }
            future.completeExceptionally(
                    new IOException("Job channel outbound byte budget saturated: " + command));
            return;
        }
        enqueueFrame(frame, budget, future);
    }

    /** Enqueue a peer reply on the dedicated priority byte pool so requests never starve it. */
    private void sendReply(long id, String command, Object... args) {
        Frame frame;
        try {
            frame = serializeFrame(id, command, MAX_PRIORITY_BYTES, args);
        } catch (IllegalStateException oversized) {
            if (!FAILURE.equals(command)) {
                sendReply(id, FAILURE, "Job IPC reply exceeds byte limit");
            } else {
                fail(oversized);
            }
            return;
        } catch (Exception e) {
            fail(e);
            return;
        }
        int size = frame.size();
        if (!priorityOutboundBytes.tryAcquire(size)) {
            fail(new IOException("Job IPC reply write queue full"));
            return;
        }
        enqueueFrame(frame, priorityOutboundBytes, null);
    }

    private void enqueueFrame(
            Frame frame, Semaphore budget, CompletableFuture<Object> requestFuture) {
        int size = frame.size();
        try {
            writer.execute(
                    () -> {
                        try {
                            output.writeInt(size);
                            frame.writeTo(output);
                            output.flush();
                        } catch (IOException e) {
                            fail(e);
                        } finally {
                            budget.release(size);
                        }
                    });
        } catch (RejectedExecutionException closedWriter) {
            budget.release(size);
            if (requestFuture != null) {
                requestFuture.completeExceptionally(
                        new IOException("Job channel closed", closedWriter));
            }
        }
    }

    private void readLoop(Handler handler) {
        // Open on the reader thread so the worker registry lock never waits for child startup.
        try (DataInputStream input = new DataInputStream(openInput.get())) {
            while (!closed.get()) {
                int length = input.readInt();
                checkSize(length);
                if (!inboundBytes.tryAcquire(length)) {
                    throw new IOException("Job IPC inbound byte limit exceeded");
                }
                byte[] frame = new byte[length];
                input.readFully(frame);
                ObjectDataInput data = serializer.createObjectDataInput(frame);
                long id = data.readLong();
                String command = data.readString();
                if (RESPONSE.equals(command) || FAILURE.equals(command) || BUSY.equals(command)) {
                    inboundBytes.release(length);
                    PendingRequest req = pending.get(id);
                    CompletableFuture<Object> future = req == null ? null : req.future;
                    if (future != null) {
                        Object result = data.readObject();
                        if (BUSY.equals(command)) {
                            future.completeExceptionally(
                                    new JobProcessBusyException(String.valueOf(result)));
                        } else if (FAILURE.equals(command)) {
                            future.completeExceptionally(new IOException(String.valueOf(result)));
                        } else {
                            future.complete(result);
                        }
                    }
                } else {
                    ThreadPoolExecutor pool = handlersFor(command);
                    try {
                        pool.execute(
                                () -> {
                                    try {
                                        Object result = handler.handle(command, data);
                                        sendReply(id, RESPONSE, result);
                                    } catch (Exception e) {
                                        sendReply(id, FAILURE, e.toString());
                                    } finally {
                                        inboundBytes.release(length);
                                    }
                                });
                    } catch (RejectedExecutionException busy) {
                        inboundBytes.release(length);
                        sendReply(id, BUSY, "Job process busy handling " + command);
                    }
                }
            }
        } catch (Throwable error) {
            fail(error);
        }
    }

    private static void checkSize(int size) throws IOException {
        if (size <= 0 || size > MAX_FRAME) {
            throw new IOException("Invalid job frame length: " + size);
        }
    }

    private void fail(Throwable error) {
        if (closed.compareAndSet(false, true)) {
            writer.shutdownNow();
            handlers.shutdownNow();
            checkpoints.shutdownNow();
            control.shutdownNow();
            lease.shutdownNow();
            disconnected.accept(error);
            List<CompletableFuture<Object>> futures;
            synchronized (pending) {
                futures = new ArrayList<>(pending.size());
                for (PendingRequest req : pending.values()) {
                    futures.add(req.future);
                }
                pending.clear();
                ordinaryPending = 0;
                checkpointPending = 0;
            }
            futures.forEach(f -> f.completeExceptionally(error));
        }
    }
}
