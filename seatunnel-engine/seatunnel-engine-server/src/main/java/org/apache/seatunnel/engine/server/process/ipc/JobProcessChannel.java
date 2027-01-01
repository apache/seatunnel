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

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointFinishedOperation;
import org.apache.seatunnel.engine.server.exception.JobProcessBusyException;
import org.apache.seatunnel.engine.server.process.ipc.PendingRequests.Request;
import org.apache.seatunnel.engine.server.process.ipc.PendingRequests.TrafficClass;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.ObjectDataOutputStream;
import com.hazelcast.nio.ObjectDataInput;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Bidirectional RPC with independent request IDs in each direction. Only the owning worker holds
 * the write end of the child's input pipe.
 */
public final class JobProcessChannel implements AutoCloseable {
    public static final int MAX_FRAME = 64 * 1024 * 1024;
    static final int MAX_ORDINARY_BYTES = 32 * 1024 * 1024;
    static final int MAX_CHECKPOINT_BYTES = MAX_FRAME;
    private static final int MAX_PRIORITY_BYTES = 256 * 1024;
    private static final String CREDIT_RETURN = "credit-return";
    private final ReplyWindow replies = new ReplyWindow();
    private volatile IpcBudget budget = IpcBudget.FULL;
    private boolean negotiated;
    private static final long CHECKPOINT_BYTE_WAIT_MILLIS = 5_000L;
    public static final String TERMINAL = "terminal";
    public static final String CHECKPOINT_CALLBACK = "checkpoint-callback";
    public static final String FINAL_BARRIER = "final-barrier";
    public static final String CHECKPOINT_MASTER = "checkpoint-master";
    public static final int MAX_PENDING = 256;
    static final int RESERVED_CONTROL_PENDING = 8;
    public static final int RESERVED_CHECKPOINT_PENDING = 64;
    static final int MAX_ORDINARY_PENDING =
            MAX_PENDING - RESERVED_CONTROL_PENDING - RESERVED_CHECKPOINT_PENDING;
    private static final String RESPONSE = "response";
    private static final String FAILURE = "failure";
    private static final String BUSY = "busy";

    private final InternalSerializationService serializer;
    private final SupplierWithException<InputStream, IOException> openInput;
    private final IpcWriter writer;
    private final Consumer<Throwable> disconnected;
    private final long timeoutMillis;
    // A 64 MiB frame needs eight seconds at 8 MiB/s. The existing one-minute drain budget
    // covers the previous window owner, encoding, transmission and both small acknowledgements.
    private final long terminalTimeoutMillis;
    private final AtomicBoolean closed = new AtomicBoolean();
    // Separate outbound byte pools prevent saturated ordinary traffic from starving multi-MiB
    // checkpoint acknowledgements, control commands, leases, or peer replies.
    private final Semaphore ordinaryOutboundBytes = new Semaphore(MAX_ORDINARY_BYTES);
    // Only checkpoints wait for bytes. Two partial frames waiting on one another cannot drain.
    private final Semaphore checkpointEncoder = new Semaphore(1, true);
    private final Semaphore checkpointOutboundBytes = new Semaphore(MAX_CHECKPOINT_BYTES);
    private final Semaphore leaseOutboundBytes = new Semaphore(MAX_PRIORITY_BYTES);
    private final Semaphore priorityOutboundBytes = new Semaphore(MAX_PRIORITY_BYTES);
    private final Semaphore inboundBytes = new Semaphore(IpcBudget.FULL.inbound);
    private final PendingRequests pending = new PendingRequests();
    private final IpcDispatcher dispatcher = new IpcDispatcher();

    public JobProcessChannel(
            InternalSerializationService serializer,
            InputStream input,
            OutputStream output,
            Consumer<Throwable> disconnected) {
        this(serializer, () -> input, output, disconnected);
    }

    public JobProcessChannel(
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> openInput,
            OutputStream output,
            Consumer<Throwable> disconnected) {
        this(serializer, openInput, output, disconnected, TimeUnit.SECONDS.toMillis(60));
    }

    JobProcessChannel(
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> openInput,
            OutputStream output,
            Consumer<Throwable> disconnected,
            long timeoutMillis) {
        this(
                serializer,
                openInput,
                output,
                disconnected,
                timeoutMillis,
                PendingRequests.DRAIN_TIMEOUT_MILLIS);
    }

    /** Keep the drain budget independent of the caller timeout, including on slow test pipes. */
    JobProcessChannel(
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> openInput,
            OutputStream output,
            Consumer<Throwable> disconnected,
            long timeoutMillis,
            long terminalTimeoutMillis) {
        this.timeoutMillis = timeoutMillis;
        this.terminalTimeoutMillis = terminalTimeoutMillis;
        this.serializer = serializer;
        this.openInput = openInput;
        this.writer = new IpcWriter(output, this::fail);
        this.disconnected = disconnected;
    }

    /**
     * Only READY and the watchdog may be in flight. Shrink the initial counters in place so an
     * outstanding credit is returned to the same pool even if it arrives after publication.
     */
    public synchronized void negotiate(int offered) throws IOException {
        IpcBudget agreed = budget.narrow(offered);
        if (negotiated
                || !ordinaryOutboundBytes.tryAcquire(budget.ordinary - agreed.ordinary)
                || !checkpointOutboundBytes.tryAcquire(budget.frame - agreed.frame)
                || !inboundBytes.tryAcquire(budget.inbound - agreed.inbound)) {
            throw new IOException("Invalid or repeated job IPC negotiation");
        }
        budget = agreed;
        negotiated = true;
    }

    public int maxFrameBytes() {
        return budget.frame;
    }

    /** A handler returns a single response or throws to fail the corresponding invocation. */
    public interface Handler {
        Object handle(String command, ObjectDataInput data) throws Exception;
    }

    public void start(Handler handler) {
        daemon(() -> readLoop(handler), "job-ipc-reader").start();
    }

    static boolean isCheckpoint(String command) {
        return CHECKPOINT_CALLBACK.equals(command)
                || CHECKPOINT_MASTER.equals(command)
                || FINAL_BARRIER.equals(command);
    }

    static boolean isControl(String command) {
        return TERMINAL.equals(command)
                || "cancel".equals(command)
                || "status".equals(command)
                || "shutdown".equals(command);
    }

    static boolean isLease(String command) {
        return "lease".equals(command);
    }

    public <T> CompletableFuture<T> request(String command, Object... args) {
        return exchange(TaskIpc.trafficClassFor(command, args), command, args);
    }

    <T> CompletableFuture<T> exchange(TrafficClass trafficClass, String command, Object[] args) {
        return exchange(pending.admit(command, trafficClass), command, args);
    }

    /**
     * Only the child reporter may wait for the terminal slot. All other traffic keeps its
     * nonblocking admission path, including early failure notifications from sibling groups.
     */
    void sendTerminal(Object[] payload) throws InterruptedException {
        exchange(pending.acquireTerminal(), TERMINAL, payload).join();
    }

    private <T> CompletableFuture<T> exchange(Request request, String command, Object[] args) {
        if (request == null) {
            CompletableFuture<T> rejected = new CompletableFuture<>();
            rejected.completeExceptionally(
                    closed.get()
                            ? new IOException("Job channel closed: " + command)
                            : new JobProcessBusyException("Job channel overloaded: " + command));
            return rejected;
        }
        if ("deploy".equals(command)) {
            // The backend can stop waiting without abandoning a late deployment reply.
            request.watchDrain(timeoutMillis + PendingRequests.DRAIN_TIMEOUT_MILLIS, this::fail);
        } else if (request.trafficClass == TrafficClass.TERMINAL) {
            // Start before serialization can wait for a large reply to drain.
            request.watchDrain(terminalTimeoutMillis, this::fail);
        } else if (isCheckpointNotification(command, args)) {
            // Sink commit callbacks can legitimately run longer than the fixed IPC request
            // timeout; rely on child exit, disconnect, lease loss, or master cancellation.
        } else {
            request.expireAfter(timeoutMillis, dispatcher.replies(command), this::fail);
        }
        sendRequest(request, args);
        return (CompletableFuture<T>) (CompletableFuture<?>) request.result;
    }

    private static boolean isCheckpointNotification(String command, Object[] args) {
        return CHECKPOINT_CALLBACK.equals(command)
                && args != null
                && args.length > 0
                && (args[0] instanceof CheckpointFinishedOperation
                        || args[0] instanceof CheckpointEndOperation);
    }

    /**
     * Preserve headroom for checkpoint replies, cancellation and lease traffic. This observation
     * only affects new slot grants, never a message already in progress.
     */
    public boolean underPressure() {
        return pending.underPressure()
                || ordinaryOutboundBytes.availablePermits() < budget.ordinary / 4
                || checkpointOutboundBytes.availablePermits() < budget.frame / 4
                || priorityOutboundBytes.availablePermits() < MAX_PRIORITY_BYTES / 4
                || inboundBytes.availablePermits() < budget.frame / 4;
    }

    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        disconnect(new IOException("Job channel closed"), true);
    }

    static Thread daemon(Runnable action, String name) {
        Thread thread = new Thread(action, name);
        thread.setDaemon(true);
        return thread;
    }

    private Semaphore outboundBudgetFor(TrafficClass trafficClass) {
        switch (trafficClass) {
            case CHECKPOINT:
                return checkpointOutboundBytes;
            case LEASE:
                return leaseOutboundBytes;
            case TERMINAL:
            case STATUS:
            case CONTROL:
                return priorityOutboundBytes;
            default:
                return ordinaryOutboundBytes;
        }
    }

    private int maxFrameBytesFor(TrafficClass trafficClass) {
        switch (trafficClass) {
            case TERMINAL:
            case CHECKPOINT:
                return budget.frame;
            case LEASE:
            case STATUS:
            case CONTROL:
                return MAX_PRIORITY_BYTES / 4;
            default:
                return budget.ordinary;
        }
    }

    private IpcFrame serializeFrame(
            long id, String command, TrafficClass trafficClass, Object... args) throws IOException {
        Semaphore budget = outboundBudgetFor(trafficClass);
        boolean checkpoint = trafficClass == TrafficClass.CHECKPOINT;
        boolean terminal = trafficClass == TrafficClass.TERMINAL;
        long deadline =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CHECKPOINT_BYTE_WAIT_MILLIS);
        IpcFrame frame =
                terminal
                        ? new IpcFrame(
                                maxFrameBytes(),
                                bytes -> true,
                                IpcFrame.PAGE,
                                this::reserveTerminalWindow)
                        : new IpcFrame(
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
                releaseRequest(trafficClass, frame.capacity());
            }
            if (checkpoint) {
                checkpointEncoder.release();
            }
        }
    }

    /**
     * Distinguish a stalled pipe from a serializer failure before Hazelcast wraps either cause. An
     * interrupted or expired reservation cannot safely fall back to a small result.
     */
    private void reserveTerminalWindow() {
        try {
            replies.reserve();
        } catch (RejectedExecutionException failure) {
            fail(failure);
            throw failure;
        }
    }

    /** The terminal slot includes its first page. Only an overflow owns the shared window. */
    private void releaseRequest(TrafficClass traffic, int capacity) {
        if (traffic == TrafficClass.TERMINAL) {
            if (capacity > IpcFrame.PAGE) {
                replies.releaseTerminal();
            }
        } else {
            outboundBudgetFor(traffic).release(capacity);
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
    private void sendRequest(Request request, Object... args) {
        String command = request.command;
        TrafficClass trafficClass = request.trafficClass;
        IpcFrame frame;
        Object key;
        try {
            key = TaskIpc.orderingKey(trafficClass, args);
            frame = serializeFrame(request.id, command, trafficClass, args);
        } catch (Throwable failure) {
            // Hazelcast wraps exceptions thrown by the destination stream. Only the stream
            // can distinguish temporary pressure from an intrinsically oversized frame.
            Throwable cause = ExceptionUtils.getRootException(failure);
            if (cause instanceof IpcFrame.LimitExceeded) {
                pending.reject(
                        request,
                        new IOException(
                                "Job IPC frame exceeds "
                                        + maxFrameBytesFor(trafficClass)
                                        + "-byte limit: "
                                        + command,
                                cause));
            } else if (trafficClass == TrafficClass.TERMINAL) {
                if (closed.get() || failure instanceof Error) {
                    fail(failure);
                } else {
                    pending.reject(request, new TaskIpc.TerminalEncodingException(failure));
                }
            } else if (cause instanceof IpcFrame.OutOfCredit) {
                pending.reject(
                        request,
                        new JobProcessBusyException(
                                "Job channel outbound byte budget saturated: " + command));
            } else {
                pending.reject(
                        request,
                        new IOException(
                                "Failed to serialize job IPC request: " + command, failure));
            }
            if (failure instanceof Error) {
                throw (Error) failure;
            }
            return;
        }
        int size = frame.capacity();
        if (!pending.commit(request, frame.size(), () -> releaseRequest(trafficClass, size))) {
            releaseRequest(trafficClass, size);
            pending.reject(
                    request, new IOException("Job channel closed or request expired: " + command));
            return;
        }
        enqueueFrame(frame, trafficClass, key);
    }

    /**
     * Each reserved control request has its own fixed reply allowance. In particular the terminal
     * receipt cannot wait for a large reply or another request slot.
     */
    private IpcFrame encodeReply(long id, String command, Object value, boolean priority)
            throws IOException {
        // Lease and control replies have their own reserved bytes, including failures.
        // Ordinary errors must still fit the small reply pool without waiting for credit.
        int limit =
                priority
                        ? MAX_PRIORITY_BYTES / RESERVED_CONTROL_PENDING
                        : (RESPONSE.equals(command) ? budget.frame : IpcFrame.SMALL_REPLY);
        try {
            return replies.encode(serializer, id, command, value, limit, priority);
        } catch (IOException | RuntimeException failure) {
            // Hazelcast wraps errors thrown by the frame stream during serialization.
            if (!(ExceptionUtils.getRootException(failure) instanceof IpcFrame.LimitExceeded)) {
                throw failure;
            }
            String message =
                    FAILURE.equals(command)
                            ? "Job IPC error detail truncated"
                            : "Job IPC reply exceeds byte limit";
            return replies.encode(serializer, id, FAILURE, message, IpcFrame.SMALL_REPLY, priority);
        }
    }

    private void sendReply(IpcFrame frame, boolean priority) {
        enqueueFrame(
                frame,
                priority
                        ? TrafficClass.CONTROL
                        : frame.size() <= IpcFrame.SMALL_REPLY
                                ? TrafficClass.NOTICE
                                : TrafficClass.ORDINARY,
                null);
    }

    /**
     * Release the inbound charge exactly once. A header-only credit needs no recursive ACK. The
     * writer allows four frames per pending slot for a local request, a peer response and both
     * credit directions. Failing to enqueue any of them breaks the channel.
     */
    private void returnCredit(long id, boolean reply, String kind, int length) {
        inboundBytes.release(length);
        if (closed.get() || (reply && length <= IpcFrame.SMALL_REPLY)) {
            return;
        }
        IpcFrame credit = new IpcFrame(128, bytes -> true);
        try (ObjectDataOutputStream data = new ObjectDataOutputStream(credit, serializer)) {
            data.writeLong(id);
            data.writeString(CREDIT_RETURN);
            data.writeBoolean(reply);
            data.writeInt(length);
            data.writeString(kind);
        } catch (Exception failure) {
            fail(failure);
            return;
        }
        enqueueFrame(credit, TrafficClass.NOTICE, null);
    }

    private void enqueueFrame(IpcFrame frame, TrafficClass traffic, Object key) {
        if (!writer.offer(frame, traffic, key)) {
            fail(new IOException("Job IPC writer closed or overloaded"));
        }
    }

    private void readLoop(Handler handler) {
        // Open on the reader thread so the worker registry lock never waits for child startup.
        try (DataInputStream input = new DataInputStream(openInput.get())) {
            while (!closed.get()) {
                int length = input.readInt();
                readFrame(input, length, handler);
            }
        } catch (Throwable error) {
            fail(error);
        }
    }

    /** The reader owns the reservation until handoff, including malformed or truncated input. */
    private void readFrame(DataInputStream input, int length, Handler handler) throws IOException {
        checkSize(length);
        if (!inboundBytes.tryAcquire(length)) {
            throw new IOException("Job IPC inbound byte limit exceeded");
        }
        boolean transferred = false;
        try {
            byte[] frame = new byte[length];
            int offset = 0;
            while (length - offset > IpcFrame.PAGE) {
                input.readFully(frame, offset, IpcFrame.PAGE);
                offset += IpcFrame.PAGE;
                int inserted = 0;
                int small;
                while ((small = input.readInt()) != 0) {
                    if (small < 0 || small > IpcFrame.PAGE || ++inserted > 2) {
                        throw new IOException("Invalid interleaved IPC message length " + small);
                    }
                    readFrame(input, small, handler);
                }
            }
            input.readFully(frame, offset, length - offset);
            ObjectDataInput data = serializer.createObjectDataInput(frame);
            long id = data.readLong();
            String command = data.readString();
            if (CREDIT_RETURN.equals(command)) {
                boolean reply = data.readBoolean();
                int bytes = data.readInt();
                String kind = data.readString();
                if (reply) {
                    if (!RESPONSE.equals(kind)) {
                        throw new IOException("Unexpected reply credit type");
                    }
                    replies.acknowledge(id, bytes);
                } else {
                    pending.returnCredit(id, kind, bytes);
                }
                return;
            }
            if (RESPONSE.equals(command) || FAILURE.equals(command) || BUSY.equals(command)) {
                Request request = pending.claim(id);
                if (request == null) {
                    if (!BUSY.equals(command) && pending.isDuplicateTerminalReply(id)) {
                        return;
                    }
                    throw new IOException("Unexpected IPC reply " + id);
                }
                if (request.trafficClass == TrafficClass.TERMINAL && BUSY.equals(command)) {
                    throw new IOException("Peer rejected reserved terminal request " + id);
                }
                dispatcher
                        .replies(request.command)
                        .execute(() -> deliver(request, command, data, length));
            } else {
                boolean priority = isControl(command) || isLease(command);
                try {
                    dispatcher.dispatch(
                            command,
                            () -> handle(handler, id, command, data, length, priority),
                            () -> inboundBytes.release(length));
                } catch (RejectedExecutionException busy) {
                    if (TERMINAL.equals(command)) {
                        // There is exactly one reserved receiver for the only in-flight terminal.
                        throw new IOException("Reserved terminal handler unavailable", busy);
                    }
                    transferred = true;
                    returnCredit(id, false, command, length);
                    sendReply(
                            encodeReply(id, BUSY, "Job process busy handling " + command, priority),
                            priority);
                    return;
                }
            }
            transferred = true;
        } finally {
            if (!transferred) {
                inboundBytes.release(length);
            }
        }
    }

    /**
     * The handler still references the inbound frame while encoding its reply, including any wait
     * for the shared large-frame window. Keep that request charged until encoding finishes. The
     * opposite decoder returns reply credit independently of this handler pool.
     */
    private void handle(
            Handler handler,
            long id,
            String command,
            ObjectDataInput data,
            int length,
            boolean priority) {
        IpcFrame reply;
        try {
            if (closed.get()) {
                return;
            }
            String response = RESPONSE;
            Object result;
            try {
                result = handler.handle(command, data);
            } catch (Exception failure) {
                response = FAILURE;
                result = failure.toString();
            }
            reply = encodeReply(id, response, result, priority);
        } catch (IOException | RuntimeException failure) {
            fail(failure);
            return;
        } catch (Error fatal) {
            fail(fatal);
            throw fatal;
        } finally {
            returnCredit(id, false, command, length);
        }
        sendReply(reply, priority);
    }

    private void deliver(Request request, String command, ObjectDataInput data, int length) {
        Object result;
        try {
            if (closed.get()) {
                return;
            }
            result = request.result.isDone() ? null : data.readObject();
        } catch (Throwable malformed) {
            fail(malformed);
            return;
        } finally {
            if (isControl(request.command) || isLease(request.command)) {
                inboundBytes.release(length);
            } else {
                returnCredit(request.id, true, command, length);
            }
        }

        // No continuation retains the encoded frame or holds up the reader.
        try {
            dispatcher.replies(request.command).execute(() -> complete(request, command, result));
        } catch (RejectedExecutionException stopped) {
            fail(stopped);
        }
    }

    private void complete(Request request, String command, Object result) {
        pending.delivered(request);
        if (BUSY.equals(command)) {
            request.result.completeExceptionally(
                    new JobProcessBusyException(String.valueOf(result)));
        } else if (FAILURE.equals(command)) {
            request.result.completeExceptionally(new IOException(String.valueOf(result)));
        } else {
            request.result.complete(result);
        }
    }

    private void checkSize(int size) throws IOException {
        if (size <= 0 || size > budget.frame) {
            throw new IOException("Invalid job frame length: " + size);
        }
    }

    private void fail(Throwable error) {
        disconnect(error, false);
    }

    private void disconnect(Throwable error, boolean explicitClose) {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        var outstanding = pending.close();
        replies.close();
        writer.close();
        dispatcher.disconnect(explicitClose ? List.of() : outstanding, error);
        try {
            disconnected.accept(error);
        } finally {
            // Explicit close has a synchronous completion contract. An IO failure must
            // instead deliver continuations off the reader and the pipe writer.
            if (explicitClose) {
                for (Request request : outstanding) {
                    request.result.completeExceptionally(error);
                }
            }
        }
    }
}
