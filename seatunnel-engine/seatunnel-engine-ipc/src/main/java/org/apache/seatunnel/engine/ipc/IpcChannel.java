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

import org.apache.seatunnel.engine.ipc.channel.CallbackLifecycle;
import org.apache.seatunnel.engine.ipc.channel.DefaultCallbackLifecycle;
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
    private final CallbackLifecycle callbackLifecycle;
    private final Consumer<Throwable> disconnected;
    // Guarded by the channel monitor. Only a fully registered pipeline is published to writers.
    private IpcChannelPipeline initializing;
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
                builder(input, output).settings(settings).disconnected(disconnected),
                Scheduling.defaults());
    }

    /**
     * Configure scheduling, budgets and callback admission independently for one connection. These
     * policies are local to this endpoint. Both directions share one framing profile.
     *
     * @param input bytes from the peer
     * @param output bytes to the peer
     * @return a single-use builder that transfers stream ownership on build
     */
    public static Builder builder(InputStream input, OutputStream output) {
        return new Builder(input, output);
    }

    private <K> IpcChannel(Builder builder, Scheduling<K> scheduling) {
        disconnected = builder.disconnected;
        callbackLifecycle =
                Objects.requireNonNullElseGet(
                        builder.callbackLifecycle, DefaultCallbackLifecycle::new);
        IpcSettings settings = builder.settings;
        if (settings == null) {
            settings = IpcSettings.builder().build();
        }
        IpcBudgetPolicy policy = builder.budgetPolicy;
        if (policy == null) {
            policy = new DefaultIpcBudgetPolicy(settings);
        }
        IpcFramingProfile profile = new IpcFramingProfile(settings);
        transport =
                new IpcTransport(
                        builder.input,
                        builder.output,
                        profile,
                        scheduling.keyType,
                        scheduling.scheduler);
        encoder = new IpcFrameEncoder(settings, scheduling.keyType, policy);
        decoder = new IpcFrameDecoder(profile, settings.maxMessageBytes, policy::inboundBudget);
    }

    /** Keep the type token paired with its queue through builder configuration and assembly. */
    private static final class Scheduling<K> {
        private final Class<K> keyType;
        private final IpcWriteScheduler<K> scheduler;

        private Scheduling(Class<K> keyType, IpcWriteScheduler<K> scheduler) {
            this.keyType = Objects.requireNonNull(keyType, "keyType");
            this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        }

        private static Scheduling<Object> defaults() {
            return new Scheduling<>(Object.class, new DefaultIpcWriteScheduler());
        }
    }

    /** Configure a single stream pair on one thread. Each omitted option uses its own default. */
    public static final class Builder {
        private final InputStream input;
        private final OutputStream output;
        private IpcSettings settings;
        private Scheduling<?> scheduling;
        private IpcBudgetPolicy budgetPolicy;
        private CallbackLifecycle callbackLifecycle;
        private Consumer<Throwable> disconnected = cause -> {};
        private boolean built;

        private Builder(InputStream input, OutputStream output) {
            this.input = Objects.requireNonNull(input, "input");
            this.output = Objects.requireNonNull(output, "output");
        }

        /**
         * @param settings immutable limits and classification, otherwise the settings defaults
         * @return this builder
         */
        public Builder settings(IpcSettings settings) {
            this.settings = Objects.requireNonNull(settings, "settings");
            return this;
        }

        /**
         * Replace the default alternating queues. Non-null keys are checked before admission and
         * serialization. Frames without a key are accepted by every key type.
         *
         * @param keyType runtime type of a local ordering key
         * @param scheduler fresh, empty scheduler owned exclusively by this channel
         * @param <K> key type consumed by the scheduler
         * @return this builder
         */
        public <K> Builder scheduler(Class<K> keyType, IpcWriteScheduler<K> scheduler) {
            scheduling = new Scheduling<>(keyType, scheduler);
            return this;
        }

        /**
         * @param budgetPolicy thread-safe selector replacing the pools derived from the final
         *     settings. An optional inbound pool must cover reassembly and retained payloads.
         * @return this builder
         */
        public Builder budgetPolicy(IpcBudgetPolicy budgetPolicy) {
            this.budgetPolicy = Objects.requireNonNull(budgetPolicy, "budgetPolicy");
            return this;
        }

        /**
         * @param lifecycle fresh lifecycle for endpoint and transport callbacks on this connection.
         *     If omitted, the channel creates a {@link DefaultCallbackLifecycle}.
         * @return this builder
         */
        public Builder callbackLifecycle(CallbackLifecycle lifecycle) {
            callbackLifecycle = Objects.requireNonNull(lifecycle, "lifecycle");
            return this;
        }

        /**
         * @param disconnected notified once before stream closure. Supply this callback when the
         *     owner must unblock a stalled peer. The default takes no action.
         * @return this builder
         */
        public Builder disconnected(Consumer<Throwable> disconnected) {
            this.disconnected = Objects.requireNonNull(disconnected, "disconnected");
            return this;
        }

        /**
         * @return a channel owning these streams, ready for {@link IpcChannel#start}
         * @throws IllegalStateException if this builder already handed off its streams
         */
        public IpcChannel build() {
            if (built) {
                throw new IllegalStateException("IPC streams already assigned to a channel");
            }
            if (scheduling == null) {
                scheduling = Scheduling.defaults();
            }
            IpcChannel channel = new IpcChannel(this, scheduling);
            built = true;
            return channel;
        }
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
                            this::disconnect, callbackLifecycle, this::installTransport, endpoint);
            activate(installed);
        } catch (RuntimeException | Error failure) {
            disconnect(failure);
            throw failure;
        }
    }

    /** Let close stop dispatch before the endpoint initializer can retain the pipeline. */
    private synchronized void installTransport(IpcChannelPipeline handlers) {
        if (closed) {
            throw new IllegalStateException("IPC channel closed during initialization");
        }
        initializing = handlers.addLast(transport).addLast(decoder).addLast(encoder);
    }

    private void activate(IpcChannelPipeline installed) {
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("IPC channel closed during initialization");
            }
            initializing = null;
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
            current = pipeline;
            // Stop dispatch before a second close can return. Only a published pipeline gets
            // channelInactive because the initializer may still be registering handlers.
            if (current != null) {
                current.stopAdmission();
            } else if (initializing != null) {
                initializing.stopAdmission();
                initializing = null;
            }
            closed = true;
        }
        // The channel owns the lifecycle from construction, even if startup never completes.
        // Invoke extension code outside the channel monitor and before notifying the owner.
        stopSafely(callbackLifecycle::stopAdmission, cause);
        stopSafely(transport::stop, cause);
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

    /** Preserve the first failure while allowing the remaining shutdown steps to run. */
    private static void stopSafely(Runnable stop, Throwable cause) {
        try {
            stop.run();
        } catch (RuntimeException failure) {
            if (failure != cause) {
                cause.addSuppressed(failure);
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
