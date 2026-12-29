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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.exception.JobProcessBusyException;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.ObjectDataOutputStream;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.spi.impl.operationservice.Operation;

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
import java.util.concurrent.CompletionException;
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
import java.util.function.IntPredicate;

/**
 * Bidirectional RPC with independent request IDs in each direction. Only the owning worker holds
 * the write end of the child's input pipe.
 */
public final class JobProcessChannel implements AutoCloseable {
    static final int MAX_FRAME = 64 * 1024 * 1024;
    static final int MAX_ORDINARY_BYTES = 32 * 1024 * 1024;
    static final int MAX_CHECKPOINT_BYTES = MAX_FRAME;
    static final int MAX_PRIORITY_BYTES = MAX_FRAME;
    private static final int MAX_INBOUND_BYTES =
            MAX_ORDINARY_BYTES + MAX_CHECKPOINT_BYTES + MAX_PRIORITY_BYTES;
    private static final long CHECKPOINT_BYTE_WAIT_MILLIS = 5_000L;
    // Full terminal snapshots use ordinary capacity without waiting for lifecycle permits.
    static final String TERMINAL = "terminal";
    static final String CHECKPOINT_CALLBACK = "checkpoint-callback";
    static final String FINAL_BARRIER = "final-barrier";
    static final String CHECKPOINT_MASTER = "checkpoint-master";
    static final int MAX_PENDING = 256;
    static final int RESERVED_CONTROL_PENDING = 8;
    static final int RESERVED_CHECKPOINT_PENDING = 64;
    static final int MAX_ORDINARY_PENDING =
            MAX_PENDING - RESERVED_CONTROL_PENDING - RESERVED_CHECKPOINT_PENDING;
    private static final String RESPONSE = "response";
    private static final String FAILURE = "failure";
    private static final String BUSY = "busy";

    // Each end of the pipe bounds its own fan-out. Even when all three windows are full,
    // four of the 32 handlers remain available for nested assignments and reader callbacks.
    private final Semaphore splitRequests = new Semaphore(8, true);
    private final Semaphore barriers = new Semaphore(16, true);
    // Bound concurrent reader closes, but leave the nested CloseIdleReaderOperation free
    // to reach the master while the outer SourceNoMoreElementOperation holds a permit.
    // Readiness must not wait for a split permit held until the enumerator opens.
    private final Semaphore lifecycle = new Semaphore(4, true);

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
    // Only checkpoints wait for bytes. Two partial frames waiting on one another cannot drain.
    private final Semaphore checkpointEncoder = new Semaphore(1, true);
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
    // Local receipts never call into a task or wait for the Master. Keep their bursts off the
    // ordinary handlers needed by nested reader callbacks, and off the reserved control pool.
    private final ThreadPoolExecutor terminals =
            new ThreadPoolExecutor(
                    0,
                    1,
                    30,
                    TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(MAX_ORDINARY_PENDING),
                    r -> daemon(r, "job-ipc-terminal"));
    // Cancellation and status reports must still make progress during a burst of task RPCs.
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

    public JobProcessChannel(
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
    public interface Handler {
        Object handle(String command, ObjectDataInput data) throws Exception;
    }

    public void start(Handler handler) {
        daemon(() -> readLoop(handler), "job-ipc-reader").start();
    }

    public <E> CompletableFuture<E> sendToMaster(Operation op) {
        if (op instanceof TaskAcknowledgeOperation
                || op instanceof CheckpointErrorReportOperation) {
            return request(CHECKPOINT_MASTER, op);
        }
        if (!(op instanceof LastCheckpointNotifyOperation)) {
            return request("master", op);
        }
        // A child must confirm delivery before entering PREPARE_CLOSE. Only a BUSY reply
        // guarantees the handler never started. Timeouts and application errors cannot be retried.
        for (int attempt = 0; ; attempt++) {
            CompletableFuture<E> reply = request("master", op);
            try {
                reply.join();
                return reply;
            } catch (CompletionException failure) {
                if (!(failure.getCause() instanceof JobProcessBusyException) || attempt >= 3) {
                    throw failure;
                }
                try {
                    Thread.sleep(50L * (attempt + 1));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new CompletionException(interrupted);
                }
            }
        }
    }

    public <E> CompletableFuture<E> sendToMember(Operation op, Address address) {
        return request("member", op, address);
    }

    // The worker also forwards operations from remote members, including thread-mode senders.
    <E> CompletableFuture<E> invoke(Operation op, Address caller) {
        return request("invoke", op, caller);
    }

    public <E> CompletableFuture<E> request(String command, Object... args) {
        Object op = args.length == 0 ? null : args[0];
        boolean notification = "event".equals(command) || "report".equals(command);
        Semaphore window;
        if (op instanceof RequestSplitOperation || op instanceof RestoredSplitOperation) {
            window = splitRequests;
        } else if (op != null && op.getClass() == BarrierFlowOperation.class) {
            // SinkPrepareCommitOperation extends BarrierFlowOperation but is a nested callback.
            window = barriers;
        } else if (op instanceof SourceRegisterOperation
                || op instanceof SourceNoMoreElementOperation
                || op instanceof SinkRegisterOperation
                || op instanceof GetTaskGroupAddressOperation
                || op instanceof TaskReportStatusOperation
                || notification) {
            window = lifecycle;
        } else {
            return requestInternal(command, args);
        }
        try {
            if (notification) {
                // Cancellation interrupts task threads before close. Match the caller's join()
                // and preserve the interrupt flag while delivering close events and metrics.
                window.acquireUninterruptibly();
            } else {
                window.acquire();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CompletionException(e);
        }
        try {
            CompletableFuture<E> reply = requestInternal(command, args);
            reply.whenComplete((result, error) -> window.release());
            return reply;
        } catch (RuntimeException | Error failure) {
            window.release();
            throw failure;
        }
    }

    private ThreadPoolExecutor handlersFor(String command) {
        if (TERMINAL.equals(command)) {
            return terminals;
        }
        if (isCheckpoint(command)) {
            return checkpoints;
        }
        return isLease(command) ? lease : (isControl(command) ? control : handlers);
    }

    private static boolean isCheckpoint(String command) {
        return CHECKPOINT_CALLBACK.equals(command)
                || CHECKPOINT_MASTER.equals(command)
                || FINAL_BARRIER.equals(command);
    }

    private static boolean isControl(String command) {
        return "cancel".equals(command) || "status".equals(command) || "shutdown".equals(command);
    }

    private static boolean isLease(String command) {
        return "lease".equals(command);
    }

    // A restored split can be as large as its checkpoint. Charge both hops to the
    // same bounded state budget without moving nested member calls to the callback pool.
    private static TrafficClass trafficClassFor(String command, Object[] args) {
        if (isControl(command) || isLease(command)) {
            return TrafficClass.CONTROL;
        }
        if (isCheckpoint(command)
                || (("member".equals(command) || "invoke".equals(command))
                        && args.length > 0
                        && (args[0] instanceof RestoredSplitOperation
                                || args[0] instanceof AssignSplitOperation))) {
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
    private <T> CompletableFuture<T> requestInternal(String command, Object[] args) {
        long id = sequence.incrementAndGet();
        CompletableFuture<Object> future = new CompletableFuture<>();
        TrafficClass trafficClass = trafficClassFor(command, args);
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
            future = sendRequest(id, command, trafficClass, future, args);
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
    public static final class Frame extends ByteArrayOutputStream {
        private final int limit;

        private final IntPredicate acquire;
        private int charged;

        public Frame(int limit) {
            this(limit, bytes -> true);
        }

        Frame(int limit, IntPredicate acquire) {
            this.limit = limit;
            this.acquire = acquire;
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
            // Reserve before ByteArrayOutputStream grows, including concurrent encoders.
            if (!acquire.test(additional)) {
                throw new RejectedExecutionException("Job IPC outbound byte budget saturated");
            }
            charged += additional;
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

    private Frame serializeFrame(long id, String command, TrafficClass trafficClass, Object... args)
            throws IOException {
        Semaphore budget = outboundBudgetFor(trafficClass);
        boolean checkpoint = trafficClass == TrafficClass.CHECKPOINT;
        long deadline =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CHECKPOINT_BYTE_WAIT_MILLIS);
        Frame frame =
                new Frame(
                        maxFrameBytesFor(trafficClass),
                        checkpoint
                                ? bytes -> acquireCheckpointBytes(bytes, deadline)
                                : budget::tryAcquire);
        if (checkpoint) {
            try {
                if (!checkpointEncoder.tryAcquire(
                        CHECKPOINT_BYTE_WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
                    throw new IOException("Timed out waiting for checkpoint encoder");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted waiting for checkpoint encoder", e);
            }
        }
        boolean complete = false;
        try {
            try (ObjectDataOutputStream data = new ObjectDataOutputStream(frame, serializer)) {
                data.writeLong(id);
                data.writeString(command);
                for (Object arg : args) {
                    data.writeObject(arg);
                }
            }
            complete = true;
            return frame;
        } finally {
            // The writer owns only complete frames. Return every partial charge on failure.
            if (!complete) {
                budget.release(frame.charged);
            }
            if (checkpoint) {
                checkpointEncoder.release();
            }
        }
    }

    private boolean acquireCheckpointBytes(int bytes, long deadline) {
        if (checkpointOutboundBytes.tryAcquire(bytes)) {
            return true;
        }
        while (!closed.get()) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                return false;
            }
            try {
                if (checkpointOutboundBytes.tryAcquire(
                        bytes, Math.min(100L, remainingMs), TimeUnit.MILLISECONDS)) {
                    return true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RejectedExecutionException("Interrupted waiting for checkpoint bytes", e);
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
    private CompletableFuture<Object> sendRequest(
            long id,
            String command,
            TrafficClass trafficClass,
            CompletableFuture<Object> future,
            Object... args) {
        Semaphore budget = outboundBudgetFor(trafficClass);
        int maxBytes = maxFrameBytesFor(trafficClass);
        Frame frame;
        try {
            frame = serializeFrame(id, command, trafficClass, args);
        } catch (RejectedExecutionException saturated) {
            future.completeExceptionally(
                    new IOException(
                            "Job channel outbound byte budget saturated: " + command, saturated));
            return future;
        } catch (IllegalStateException oversized) {
            future.completeExceptionally(
                    new IOException(
                            "Job IPC frame exceeds " + maxBytes + "-byte limit: " + command,
                            oversized));
            return future;
        } catch (Exception e) {
            future.completeExceptionally(
                    new IOException("Failed to serialize job IPC request: " + command, e));
            return future;
        }
        if (closed.get()) {
            budget.release(frame.size());
            future.completeExceptionally(new IOException("Job channel closed: " + command));
            return future;
        }
        // Flushing the pipe does not free the peer's handler buffer. Keep the charge until
        // the peer replies, even if the caller cancels its view of the request. Capture only
        // the size here so the writer can discard the serialized frame immediately.
        int size = frame.size();
        CompletableFuture<Object> result =
                future.whenComplete((value, error) -> budget.release(size));
        enqueueFrame(frame, future);
        return result;
    }

    /** Enqueue a peer reply on the dedicated priority byte pool so requests never starve it. */
    private void sendReply(long id, String command, Object... args) {
        Frame frame;
        try {
            frame = serializeFrame(id, command, TrafficClass.CONTROL, args);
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
        enqueueFrame(frame, null);
    }

    private void enqueueFrame(Frame frame, CompletableFuture<Object> requestFuture) {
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
                            // Replies have no acknowledgement of their own.
                            if (requestFuture == null) {
                                priorityOutboundBytes.release(size);
                            }
                        }
                    });
        } catch (RejectedExecutionException closedWriter) {
            if (requestFuture == null) {
                priorityOutboundBytes.release(size);
            } else {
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
                                        Object result;
                                        try {
                                            result = handler.handle(command, data);
                                        } finally {
                                            // A reply allows the sender to reuse these bytes.
                                            inboundBytes.release(length);
                                        }
                                        sendReply(id, RESPONSE, result);
                                    } catch (Exception e) {
                                        sendReply(id, FAILURE, e.toString());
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
            terminals.shutdownNow();
            checkpoints.shutdownNow();
            control.shutdownNow();
            lease.shutdownNow();
            try {
                disconnected.accept(error);
            } finally {
                failPending(error);
            }
        }
    }

    private void failPending(Throwable error) {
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
