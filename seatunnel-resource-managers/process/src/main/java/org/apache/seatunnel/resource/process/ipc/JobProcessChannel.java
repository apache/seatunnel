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

package org.apache.seatunnel.resource.process.ipc;

import org.apache.seatunnel.common.utils.function.SupplierWithException;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelInitializer;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.resource.process.ipc.codec.IpcFrameDecoder;
import org.apache.seatunnel.resource.process.ipc.codec.IpcFrameEncoder;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcCommand;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcRequest;
import org.apache.seatunnel.resource.process.ipc.rpc.IpcDispatcher;
import org.apache.seatunnel.resource.process.ipc.rpc.PendingRequests;
import org.apache.seatunnel.resource.process.ipc.transport.IpcTransport;

import com.hazelcast.internal.serialization.InternalSerializationService;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * One full-duplex RPC connection between a registered worker and one child JVM.
 *
 * <p>Each direction has its own request ID sequence. The reader matches replies by ID and hands
 * requests to the dispatcher. Caller callbacks run outside the reader. A task handler can therefore
 * wait for a nested call to its peer without blocking the reader that must receive the reply.
 */
public final class JobProcessChannel implements AutoCloseable {
    private final IpcTransport transport;
    private final IpcSettings settings;
    private final IpcFrameEncoder encoder;
    private final IpcFrameDecoder decoder;
    private final Consumer<Throwable> disconnected;
    private final PendingRequests requests;

    /** Returns a local pressure signal without sending another request to a busy child. */
    public boolean underPressure() {
        return requests.underPressure() || encoder.underPressure() || decoder.underPressure();
    }

    public IpcSettings settings() {
        return settings;
    }

    public int pendingRequests() {
        return requests.size();
    }

    public int inboundBytes() {
        return decoder.usedBytes();
    }

    public int outboundBytes() {
        return encoder.usedBytes();
    }

    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong sequence = new AtomicLong();
    private volatile IpcChannelPipeline pipeline;

    /**
     * Creates a connection over streams that are already open. The owning process supplies the
     * streams and handles disconnects.
     */
    public JobProcessChannel(
            InternalSerializationService serializer,
            InputStream input,
            OutputStream output,
            Consumer<Throwable> disconnected) {
        this(serializer, input, output, disconnected, IpcSettings.defaults());
    }

    public JobProcessChannel(
            InternalSerializationService serializer,
            InputStream input,
            OutputStream output,
            Consumer<Throwable> disconnected,
            IpcSettings settings) {
        this(serializer, () -> input, output, disconnected, settings);
    }

    /**
     * Defers opening the incoming pipe until the reader starts. This allows the driver to register
     * a new process with its watch before waiting for a reply stream.
     *
     * @param serializer local serializer shared with the task runtime
     * @param openInput opens the incoming stream on the reader thread
     * @param output outgoing process stream
     * @param disconnected called once after the pipeline observes disconnection
     */
    public JobProcessChannel(
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> openInput,
            OutputStream output,
            Consumer<Throwable> disconnected) {
        this(serializer, openInput, output, disconnected, IpcSettings.defaults());
    }

    public JobProcessChannel(
            InternalSerializationService serializer,
            SupplierWithException<InputStream, IOException> openInput,
            OutputStream output,
            Consumer<Throwable> disconnected,
            IpcSettings settings) {
        this.settings = settings;
        this.requests = new PendingRequests(settings);
        this.encoder = new IpcFrameEncoder(serializer, settings);
        this.decoder = new IpcFrameDecoder(serializer, settings);
        this.transport = new IpcTransport(openInput, output, settings.maxPending());
        this.disconnected = disconnected;
    }

    /**
     * Registers the common transport, codecs, reply correlation and request dispatcher before
     * installing the endpoint handlers.
     *
     * @param endpoint handlers for the worker or its executor
     * @throws IllegalStateException if the channel has already been started or closed
     */
    public synchronized void start(IpcChannelInitializer endpoint) {
        if (pipeline != null || closed.get()) {
            throw new IllegalStateException("IPC channel already started or closed");
        }
        pipeline =
                IpcChannelPipeline.initialize(
                        this::fail,
                        handlers -> {
                            handlers.addLast(transport)
                                    .addLast(decoder)
                                    .addLast(encoder)
                                    .addLast(requests)
                                    .addLast(new IpcDispatcher(settings));
                            endpoint.initChannel(handlers);
                        });
        pipeline.fireChannelActive();
    }

    /**
     * Sends a request from the pipeline tail and returns a caller-owned view of its result.
     *
     * <p>Cancelling the view does not cancel the remote operation or return its byte budget. The
     * request remains charged until a reply arrives or the connection closes.
     *
     * @param command contract shared with the receiving handler
     * @param payload value to encode using this command
     * @param <T> payload type
     * @param <R> expected reply type
     * @return future completed by the matching reply, admission failure or disconnect
     */
    public <T, R> CompletableFuture<R> request(IpcCommand<T, R> command, T payload) {
        IpcRequest<T, R> request = new IpcRequest<>(sequence.incrementAndGet(), command, payload);
        IpcChannelPipeline current = pipeline;
        if (current == null || closed.get()) {
            request.completion()
                    .completeExceptionally(
                            new IOException("Job channel is not active: " + command.type()));
        } else {
            try {
                current.write(request);
            } catch (Exception failure) {
                request.completion().completeExceptionally(failure);
            }
        }
        return request.response();
    }

    /** Sends a signal whose command declares an empty request body. */
    public <R> CompletableFuture<R> request(IpcCommand<Void, R> signal) {
        return request(signal, null);
    }

    /**
     * Publishes one terminal event for competing reader, writer and timeout failures. Cleanup runs
     * outside the channel monitor.
     */
    private void fail(Throwable cause) {
        IpcChannelPipeline current;
        synchronized (this) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            current = pipeline;
        }
        try {
            if (current != null) {
                current.fireChannelInactive(cause);
            }
        } finally {
            disconnected.accept(cause);
        }
    }

    /**
     * Stops the connection and fails outstanding requests. Repeated close attempts are harmless.
     */
    @Override
    public void close() {
        fail(new IOException("Job channel closed"));
    }
}
