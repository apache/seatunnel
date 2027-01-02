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

package org.apache.seatunnel.engine.ipc.transport;

import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.engine.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.engine.ipc.codec.EncodedFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;

/**
 * Connects an already open stream pair to a pipeline. One reader decodes incoming frames and one
 * writer drains the scheduled frames. The owner creates the underlying connection.
 */
public final class IpcTransport implements IpcOutboundHandler<EncodedFrame<?>> {
    private final DataInputStream input;
    private final OutputStream output;
    private final IpcWriter<?> writer;
    private Thread readerThread;
    private Thread writerThread;
    private volatile boolean closed;

    /**
     * Takes ownership of the two streams, including shutdown before activation.
     *
     * @param input blocking input whose close unblocks a pending read
     * @param output output whose close unblocks a pending write
     * @param profile framing rules that the writer sends once before the first frame
     */
    public IpcTransport(InputStream input, OutputStream output, IpcFramingProfile profile) {
        this(input, output, profile, Object.class, new DefaultIpcWriteScheduler());
    }

    /**
     * Connect the reader and writer to an established pair of streams.
     *
     * @param input stream owned by the reader
     * @param output stream owned by the writer
     * @param profile wire rules, independent of the local scheduling policy
     * @param keyType runtime key type shared with the encoder
     * @param scheduler empty, exclusively owned queue for this connection
     * @param <K> local key type accepted by the scheduler
     */
    public <K> IpcTransport(
            InputStream input,
            OutputStream output,
            IpcFramingProfile profile,
            Class<K> keyType,
            IpcWriteScheduler<K> scheduler) {
        this.input = new DataInputStream(Objects.requireNonNull(input, "input"));
        this.output = Objects.requireNonNull(output, "output");
        writer =
                new IpcWriter<>(
                        output, Objects.requireNonNull(profile, "profile"), keyType, scheduler);
    }

    @Override
    public EncodedFrame<?> matchOutbound(Object message) {
        return IpcOutboundHandler.match(EncodedFrame.class, message);
    }

    @Override
    public void channelActive(IpcChannelHandlerContext ctx) {
        ctx.fireChannelActive();
        // An endpoint can close inline or from another thread during activation. Publish and
        // start both loops under the same lock that stop uses to take their references.
        synchronized (this) {
            if (closed || ctx.isInactive()) {
                return;
            }
            readerThread = daemon(() -> read(ctx), "ipc-reader");
            writerThread = daemon(() -> writer.drain(ctx::close), "ipc-writer");
            writerThread.start();
            readerThread.start();
        }
    }

    private void read(IpcChannelHandlerContext ctx) {
        try {
            // Once admission stops, dispatch returns without reading even if stop() is pending.
            while (!closed && !ctx.isInactive()) {
                ctx.fireChannelRead(input);
            }
        } catch (Throwable failure) {
            ctx.close(failure);
        }
    }

    @Override
    public void write(IpcChannelHandlerContext ctx, EncodedFrame<?> frame) throws IOException {
        writer.enqueue(frame);
    }

    /** Stop accepting frames and wake both loops without waiting for either stream. */
    public void stop() {
        stop(null, () -> {});
    }

    /**
     * Stops admission and drains queued frames before notifying the owner outside both locks.
     * Interrupting a thread blocked on an interruptible NIO channel can close the channel, so
     * interrupt the loops only after the notification returns or throws.
     *
     * @param cause original disconnect cause to retain cleanup failures, or null for standalone
     *     shutdown where failures propagate directly
     * @param beforeInterrupt notification that must not wait for either loop to exit
     */
    public void stop(Throwable cause, Runnable beforeInterrupt) {
        Objects.requireNonNull(beforeInterrupt, "beforeInterrupt");
        Thread reader;
        Thread sender;
        synchronized (this) {
            closed = true;
            reader = readerThread;
            sender = writerThread;
        }
        try {
            try {
                writer.close();
            } catch (RuntimeException failure) {
                recordFailure(cause, failure);
            }
            beforeInterrupt.run();
        } finally {
            interrupt(reader, cause);
            interrupt(sender, cause);
        }
    }

    /**
     * Close the physical streams after logical disconnection. A pipe can block in flush until the
     * owner terminates its peer. Preserve the first cause if either close fails.
     */
    public void close(Throwable cause) {
        if (!closed) {
            stop();
        }
        try {
            close(input, cause);
        } finally {
            close(output, cause);
        }
    }

    private static void close(Closeable stream, Throwable cause) {
        try {
            stream.close();
        } catch (IOException | RuntimeException failure) {
            if (failure != cause) {
                cause.addSuppressed(failure);
            }
        }
    }

    private static void interrupt(Thread thread, Throwable cause) {
        if (thread != null && thread != Thread.currentThread()) {
            try {
                thread.interrupt();
            } catch (RuntimeException failure) {
                recordFailure(cause, failure);
            }
        }
    }

    private static void recordFailure(Throwable cause, RuntimeException failure) {
        if (cause == null) {
            throw failure;
        }
        if (cause != failure) {
            cause.addSuppressed(failure);
        }
    }

    private static Thread daemon(Runnable action, String name) {
        Thread thread = new Thread(action, name);
        thread.setDaemon(true);
        return thread;
    }
}
