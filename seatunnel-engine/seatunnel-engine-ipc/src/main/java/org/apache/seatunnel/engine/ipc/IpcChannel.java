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

package org.apache.seatunnel.engine.ipc;

import org.apache.seatunnel.engine.ipc.channel.IpcChannelInitializer;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameDecoder;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameEncoder;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;

/**
 * Full-duplex framed communication over two connected streams. A channel owns its streams and
 * serves one connection. The endpoint supplies message types, payload codecs and handlers.
 *
 * <p>Reads run on one reader thread. Handlers can write back through their contexts but must hand
 * off blocking work, especially anything waiting for another inbound frame. Concurrent callers
 * encode on their own threads. A single writer preserves enqueue order within each traffic class.
 *
 * <p>Closing aborts queued writes. A successful write only means local admission. The endpoint
 * decides how to acknowledge delivery and what to do if a connection fails after admission.
 */
public final class IpcChannel implements AutoCloseable {
    private final IpcSettings settings;
    private final IpcTransport transport;
    private final Consumer<Throwable> disconnected;
    private volatile IpcChannelPipeline pipeline;
    private volatile boolean closed;
    private boolean started;
    // Guarded by this. A concurrent close can notify the owner immediately, but must not
    // deliver channelInactive ahead of a channelActive callback already in progress.
    private Thread activatingThread;
    private Throwable deferredClose;

    /**
     * Takes ownership of an established connection. On disconnect the owner is notified before
     * either stream is closed so it can unblock I/O, for example by terminating a stalled peer. The
     * callback must not wait for physical stream closure.
     *
     * @param input bytes from the peer
     * @param output bytes to the peer
     * @param settings framing and buffer limits
     * @param disconnected notified once on explicit close, end of stream or terminal failure
     */
    public IpcChannel(
            InputStream input,
            OutputStream output,
            IpcSettings settings,
            Consumer<Throwable> disconnected) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.disconnected = Objects.requireNonNull(disconnected, "disconnected");
        transport = new IpcTransport(input, output);
    }

    /**
     * Installs the transport and codecs before the endpoint handlers. Registration ends before
     * activation. Inbound messages travel towards the endpoint and writes travel in reverse.
     *
     * @param endpoint installs application handlers in read order
     * @throws IllegalStateException if this channel has already been started or closed
     */
    public void start(IpcChannelInitializer endpoint) {
        synchronized (this) {
            if (started || closed) {
                throw new IllegalStateException("IPC channel already started or closed");
            }
            started = true;
        }
        try {
            IpcChannelPipeline installed =
                    IpcChannelPipeline.initialize(
                            this::disconnect,
                            handlers -> {
                                handlers.addLast(transport)
                                        .addLast(new IpcFrameDecoder(settings))
                                        .addLast(new IpcFrameEncoder(settings));
                                endpoint.initChannel(handlers);
                            });
            activate(installed);
        } catch (RuntimeException | Error failure) {
            disconnect(failure);
            throw failure;
        }
    }

    private void activate(IpcChannelPipeline installed) {
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("IPC channel closed during initialization");
            }
            activatingThread = Thread.currentThread();
            pipeline = installed;
        }
        try {
            installed.fireChannelActive();
        } finally {
            Throwable cause;
            synchronized (this) {
                activatingThread = null;
                cause = deferredClose;
                deferredClose = null;
            }
            if (cause != null) {
                finishClose(installed, cause);
            }
        }
    }

    /**
     * Submits a message without waiting for the peer. For an {@link OutboundFrame} sent through the
     * built-in encoder and transport, success means the local writer accepted the frame. A custom
     * outbound handler can also consume a message and return successfully without enqueueing a
     * frame.
     *
     * @param message outbound value to encode now. A transferred {@code IpcPayload} remains
     *     immutable throughout the asynchronous write and any subsequent reuse.
     * @throws IOException if the channel is inactive or the payload is too large
     * @throws RejectedExecutionException if the frame or byte budget is exhausted
     * @throws Exception if a handler or payload encoder fails
     */
    public void write(Object message) throws Exception {
        IpcChannelPipeline current = pipeline;
        if (current == null || closed) {
            throw new IOException("IPC channel is not active");
        }
        current.write(Objects.requireNonNull(message, "message"));
    }

    private void disconnect(Throwable cause) {
        Objects.requireNonNull(cause, "cause");
        IpcChannelPipeline current;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            current = pipeline;
            if (current != null) {
                current.stopAdmission();
            }
        }
        transport.stop();
        // Closing a process pipe can wait for a writer that only the owner can unblock.
        try {
            disconnected.accept(cause);
        } finally {
            if (!deferCloseDuringActivation(cause)) {
                finishClose(current, cause);
            }
        }
    }

    // Never wait for the activating thread. A handler may itself be waiting for this close.
    // An inline ctx.close() keeps its synchronous teardown.
    private synchronized boolean deferCloseDuringActivation(Throwable cause) {
        if (activatingThread == null || activatingThread == Thread.currentThread()) {
            return false;
        }
        deferredClose = cause;
        return true;
    }

    private void finishClose(IpcChannelPipeline current, Throwable cause) {
        try {
            if (current != null) {
                current.fireChannelInactive(cause);
            }
        } finally {
            transport.close(cause);
        }
    }

    /**
     * Aborts this connection and releases queued buffers. Repeated closes are harmless. If another
     * thread is activating a handler, it delivers the terminal event and closes the streams on
     * return. The owner is still notified immediately so it can unblock the peer.
     */
    @Override
    public void close() {
        disconnect(new IOException("IPC channel closed"));
    }
}
