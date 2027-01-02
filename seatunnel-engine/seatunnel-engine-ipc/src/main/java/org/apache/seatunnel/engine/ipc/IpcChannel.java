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
import org.apache.seatunnel.engine.ipc.flow.DefaultIpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;
import org.apache.seatunnel.engine.ipc.transport.DefaultIpcWriteScheduler;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;
import org.apache.seatunnel.engine.ipc.transport.IpcWriteScheduler;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Full-duplex framed communication over two connected streams. A channel owns its streams and
 * serves one connection. The endpoint supplies message types, payload codecs and handlers.
 *
 * <p>Reads run on one reader thread. Handlers can write back through their contexts but must hand
 * off blocking work, especially anything waiting for another inbound frame. Concurrent callers
 * encode on their own threads. A single writer uses the selected scheduler. The default preserves
 * enqueue order within each traffic class.
 *
 * <p>Closing aborts queued writes. A successful write only means local admission. The endpoint
 * decides how to acknowledge delivery and what to do if a connection fails after admission.
 */
public final class IpcChannel implements AutoCloseable {
    private final IpcFrameEncoder encoder;
    private final IpcFrameDecoder decoder;
    private final IpcTransport transport;
    private final Consumer<Throwable> disconnected;
    private volatile IpcChannelPipeline pipeline;
    private volatile boolean closed;
    private boolean started;

    /**
     * Takes ownership of an established connection. On disconnect the owner is notified before
     * either stream is closed so it can unblock I/O, for example by terminating a stalled peer. The
     * callback must not wait for physical stream closure or release state still used by handlers.
     * Handlers release their own resources in channelInactive after admitted callbacks exit.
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
        this(
                input,
                output,
                settings,
                new DefaultIpcWriteScheduler(),
                new DefaultIpcBudgetPolicy(settings),
                disconnected);
    }

    /**
     * Create a channel with local scheduling and admission policies. Each policy can be customized
     * independently by passing {@link DefaultIpcWriteScheduler} or {@link DefaultIpcBudgetPolicy}
     * for the other. Both directions share one wire profile. Scheduling keys and budget selections
     * stay local to this endpoint. An optional inbound pool must cover reassembly and any async
     * ownership transfers. Exhausting it fails the connection before the payload is read.
     *
     * @param input bytes from the peer
     * @param output bytes to the peer
     * @param settings immutable framing and buffer limits
     * @param scheduler fresh scheduler owned exclusively by this channel
     * @param budgetPolicy thread-safe pool selector replacing the default admission limits
     * @param disconnected called once before stream closure to unblock pending I/O
     * @param <K> type of the optional outbound ordering key
     */
    public <K> IpcChannel(
            InputStream input,
            OutputStream output,
            IpcSettings settings,
            IpcWriteScheduler<K> scheduler,
            IpcBudgetPolicy budgetPolicy,
            Consumer<Throwable> disconnected) {
        this.disconnected = Objects.requireNonNull(disconnected, "disconnected");
        IpcFramingProfile profile =
                new IpcFramingProfile(Objects.requireNonNull(settings, "settings"));
        transport = new IpcTransport(input, output, profile, scheduler);
        encoder = new IpcFrameEncoder(settings, transport.orderingKeyType(), budgetPolicy);
        decoder =
                new IpcFrameDecoder(profile, settings.maxMessageBytes, budgetPolicy::inboundBudget);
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
                            handlers ->
                                    handlers.addLast(transport).addLast(decoder).addLast(encoder),
                            endpoint);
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
            pipeline = installed;
        }
        installed.fireChannelActive();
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
     * @throws IpcBudgetException if local admission fails. Its reason distinguishes a reservation
     *     that can never fit from temporarily exhausted bytes or frame slots.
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
        try {
            transport.stop();
        } catch (RuntimeException failure) {
            // A faulty scheduler must not suppress owner notification or physical cleanup.
            if (failure != cause) {
                cause.addSuppressed(failure);
            }
        }
        // Closing a process pipe can wait for a writer that only the owner can unblock.
        try {
            disconnected.accept(cause);
        } finally {
            // Arm teardown only after the owner had a chance to unblock the peer. If the last
            // callback left during notification, this thread can finish closing immediately.
            if (current == null) {
                transport.close(cause);
            } else {
                current.fireChannelInactive(cause, () -> transport.close(cause));
            }
        }
    }

    /**
     * Stops admission and notifies the owner once. Never waits for an endpoint callback, even when
     * called from that callback. The last callback to exit delivers the terminal event and closes
     * the streams if they could not be closed immediately.
     */
    @Override
    public void close() {
        disconnect(new IOException("IPC channel closed"));
    }
}
