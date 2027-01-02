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

package org.apache.seatunnel.engine.ipc.channel;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * Ordered, bidirectional chain of handlers for one connection.
 *
 * <p>Reads start at the transport and advance towards the endpoint. Writes start at the tail and
 * travel in reverse order. A handler can consume an event or use its context to continue from the
 * adjacent handler. The chain is immutable once published to the reader and dispatch threads.
 */
public final class IpcChannelPipeline {
    private enum RegistrationPhase {
        TRANSPORT,
        ENDPOINT,
        FROZEN
    }

    private final Consumer<Throwable> closeChannel;
    private final CallbackLifecycle lifecycle;
    private final CallbackAdmission transportAdmission;

    private final IpcChannelHandlerContext head;
    private IpcChannelHandlerContext tail;
    private RegistrationPhase phase;
    private volatile boolean dispatchStopped;

    private IpcChannelPipeline(Consumer<Throwable> close, CallbackLifecycle lifecycle) {
        closeChannel = Objects.requireNonNull(close, "close");
        this.lifecycle = Objects.requireNonNull(lifecycle, "lifecycle");
        transportAdmission =
                Objects.requireNonNull(lifecycle.transportAdmission(), "transportAdmission");
        phase = RegistrationPhase.TRANSPORT;
        head = new IpcChannelHandlerContext(this, transportAdmission);
        tail = head;
    }

    boolean isInactive() {
        return dispatchStopped || !lifecycle.isActive();
    }

    /**
     * Stop before matching or activating a handler if shutdown overlaps its admission hook. A
     * successful entry still needs its matching leave, even when dispatch is skipped.
     */
    boolean tryEnter(CallbackAdmission admission) {
        if (dispatchStopped || !admission.tryEnter()) {
            return false;
        }
        if (dispatchStopped) {
            admission.leave();
            return false;
        }
        return true;
    }

    void close(Throwable cause) {
        closeChannel.accept(cause);
    }

    /**
     * Builds the chain and freezes registration before the first event is delivered.
     *
     * @param close callback that closes the owning connection on fatal failure
     * @param initializer installs common and endpoint-specific steps in read order
     * @return initialized pipeline for one connection
     */
    public static IpcChannelPipeline initialize(
            Consumer<Throwable> close, IpcChannelInitializer initializer) {
        return initialize(close, handlers -> {}, initializer);
    }

    /**
     * Separates blocking stream operations from endpoint callbacks. A decoder waiting for input may
     * need stream closure to return, so it cannot hold a reference that delays that closure. The
     * decoded frames it forwards still go through normal endpoint admission.
     *
     * @param close requests shutdown of the owning connection
     * @param transport installs the internal transport and codecs
     * @param endpoint installs handlers whose resources are released on the terminal event
     * @return the frozen pipeline for this connection
     */
    public static IpcChannelPipeline initialize(
            Consumer<Throwable> close,
            IpcChannelInitializer transport,
            IpcChannelInitializer endpoint) {
        return initialize(close, new DefaultCallbackLifecycle(), transport, endpoint);
    }

    /**
     * Binds one lifecycle to both handler groups before registration starts.
     *
     * @param close requests shutdown of the owning connection
     * @param lifecycle fresh callback lifecycle for this connection
     * @param transport installs the transport and codecs using the transport gate
     * @param endpoint installs handlers protected until each callback returns
     * @return the frozen pipeline for this connection
     */
    public static IpcChannelPipeline initialize(
            Consumer<Throwable> close,
            CallbackLifecycle lifecycle,
            IpcChannelInitializer transport,
            IpcChannelInitializer endpoint) {
        IpcChannelPipeline pipeline = new IpcChannelPipeline(close, lifecycle);
        try {
            transport.initChannel(pipeline);
            pipeline.phase = RegistrationPhase.ENDPOINT;
            endpoint.initChannel(pipeline);
        } finally {
            pipeline.phase = RegistrationPhase.FROZEN;
        }
        return pipeline;
    }

    /**
     * Appends a handler during initialization. Duplex handlers participate in both directions.
     *
     * @param handler instance owned by this connection
     * @return this pipeline for ordered registration
     * @throws IllegalStateException if the pipeline has already been published
     */
    public IpcChannelPipeline addLast(IpcChannelHandler handler) {
        CallbackAdmission admission = currentAdmission();
        tail = tail.append(Objects.requireNonNull(handler), admission);
        return this;
    }

    /**
     * Adds a handler for decoded frames. It can consume a frame or forward it to the next step.
     *
     * @param handler frame consumer or filter
     * @return this pipeline for ordered registration
     */
    public IpcChannelPipeline addLast(IpcFrameHandler handler) {
        return addLast((IpcChannelHandler) handler);
    }

    /** Bind the policy once when linking a handler. Dispatch never inspects registration state. */
    private CallbackAdmission currentAdmission() {
        switch (phase) {
            case TRANSPORT:
                return transportAdmission;
            case ENDPOINT:
                return lifecycle;
            case FROZEN:
                throw new IllegalStateException("IPC pipeline is already initialized");
            default:
                throw new AssertionError(phase);
        }
    }

    /**
     * Starts an inbound event at the head. A handler forwarding an existing event uses its context
     * instead.
     *
     * @param message first input value
     * @param <T> input type
     * @throws Exception if no handler consumes the input or a handler fails
     */
    public <T> void fireChannelRead(T message) throws Exception {
        head.fireChannelRead(message);
    }

    /**
     * Starts an outbound event at the tail. A handler forwarding a value writes through its context
     * to avoid starting the same transformation again.
     *
     * @param message application value or frame
     * @param <T> output type
     * @throws Exception if encoding or admission fails
     */
    public <T> void write(T message) throws Exception {
        tail.writeFromHere(message);
    }

    /** Activates the installed handlers before enabling reads. */
    public void fireChannelActive() {
        head.fireChannelActive();
    }

    /**
     * Stop dispatch from every existing context without invoking extension code. The channel
     * publishes this flag under its close lock, then notifies the lifecycle outside that lock.
     * Already admitted endpoint callbacks still leave through their original admission policy.
     */
    public void stopAdmission() {
        dispatchStopped = true;
    }

    /** Propagate the first close cause once all admitted callbacks have returned. */
    public void fireChannelInactive(Throwable cause) {
        fireChannelInactive(cause, () -> {});
    }

    /**
     * Deliver the terminal event and then close the streams, without waiting for active callbacks.
     * The owner calls this once after stopping admission and notifying its disconnect listener.
     *
     * @param cause first reason for closing this connection
     * @param closeStreams physical cleanup to run even if a handler fails
     */
    public void fireChannelInactive(Throwable cause, Runnable closeStreams) {
        stopAdmission();
        lifecycle.closeWhenIdle(
                () -> {
                    try {
                        head.fireChannelInactive(cause);
                    } finally {
                        closeStreams.run();
                    }
                });
    }
}
