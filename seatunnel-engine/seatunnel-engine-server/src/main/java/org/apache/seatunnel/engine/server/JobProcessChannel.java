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
    private static final int MAX_FRAME = 64 * 1024 * 1024;
    static final String CHECKPOINT_CALLBACK = "checkpoint-callback";
    private static final int MAX_PENDING = 256;
    private static final String RESPONSE = "response";
    private static final String FAILURE = "failure";
    private static final String BUSY = "busy";

    private final InternalSerializationService serializer;
    private final SupplierWithException<InputStream, IOException> openInput;
    private final DataOutputStream output;
    private final Consumer<Throwable> disconnected;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Semaphore outboundBytes = new Semaphore(MAX_FRAME);
    private final Semaphore inboundBytes = new Semaphore(MAX_FRAME);
    private final AtomicLong sequence = new AtomicLong();
    private final Map<Long, CompletableFuture<Object>> pending = new ConcurrentHashMap<>();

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
        if (CHECKPOINT_CALLBACK.equals(command)) {
            return checkpoints;
        }
        return isLease(command) ? lease : (isControl(command) ? control : handlers);
    }

    private static boolean isControl(String command) {
        return "cancel".equals(command) || "status".equals(command) || "shutdown".equals(command);
    }

    private static boolean isLease(String command) {
        return "lease".equals(command);
    }

    /** An ambiguous timeout fences the whole job process to prevent a late, untracked deploy. */
    <T> CompletableFuture<T> request(String command, Object... args) {
        long id = sequence.incrementAndGet();
        CompletableFuture<Object> future = new CompletableFuture<>();
        // The process cap bounds the worker-wide number of channels. Take the per-channel
        // permit before installing the timeout so concurrent requests cannot consume the
        // reserved control slots or create an unbounded set of timeout tasks.
        int limit = isControl(command) || isLease(command) ? MAX_PENDING : MAX_PENDING - 8;
        synchronized (pending) {
            if (closed.get() || pending.size() >= limit) {
                future.completeExceptionally(
                        new IOException("Job channel closed or overloaded: " + command));
                return (CompletableFuture<T>) (CompletableFuture<?>) future;
            }
            pending.put(id, future);
        }
        future.orTimeout(60, TimeUnit.SECONDS)
                .whenComplete(
                        (result, error) -> {
                            pending.remove(id);
                            if (error instanceof TimeoutException) {
                                fail(error);
                            }
                        });
        if (closed.get()) {
            future.completeExceptionally(
                    new IOException("Job channel closed or overloaded: " + command));
        } else {
            send(id, command, args);
        }
        return (CompletableFuture<T>) (CompletableFuture<?>) future;
    }

    /**
     * Preserve headroom for checkpoint replies, cancellation and lease traffic. This observation
     * only affects new slot grants, never a message already in progress.
     */
    boolean underPressure() {
        return pending.size() >= MAX_PENDING * 3 / 4
                || outboundBytes.availablePermits() < MAX_FRAME / 4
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

    /** Serialize one frame at a time. The writer drains the queue independently of this lock. */
    private synchronized void send(long id, String command, Object... args) {
        try {
            Frame frame = new Frame(outboundBytes.availablePermits());
            try (ObjectDataOutputStream data = new ObjectDataOutputStream(frame, serializer)) {
                data.writeLong(id);
                data.writeString(command);
                for (Object arg : args) {
                    data.writeObject(arg);
                }
            }
            if (!outboundBytes.tryAcquire(frame.size())) {
                throw new IOException("Job IPC write queue full");
            }
            writer.execute(
                    () -> {
                        try {
                            output.writeInt(frame.size());
                            frame.writeTo(output);
                            output.flush();
                        } catch (IOException e) {
                            fail(e);
                        } finally {
                            outboundBytes.release(frame.size());
                        }
                    });
        } catch (Exception e) {
            fail(e);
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
                    CompletableFuture<Object> future = pending.get(id);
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
                                        send(id, RESPONSE, result);
                                    } catch (Exception e) {
                                        send(id, FAILURE, e.toString());
                                    } finally {
                                        inboundBytes.release(length);
                                    }
                                });
                    } catch (RejectedExecutionException busy) {
                        inboundBytes.release(length);
                        send(id, BUSY, "Job process busy handling " + command);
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
            pending.values().forEach(f -> f.completeExceptionally(error));
        }
    }
}
