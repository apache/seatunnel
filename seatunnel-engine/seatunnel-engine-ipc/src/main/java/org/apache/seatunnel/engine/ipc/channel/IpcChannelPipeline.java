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
    private final CallbackLifecycle lifecycle = new CallbackLifecycle();
    // A blocked decoder may need its stream closed to return. Only endpoint callbacks pin
    // resources.
    private final CallbackAdmission transportAdmission = lifecycle::isActive;
    private final IpcChannelHandlerContext head;
    private IpcChannelHandlerContext tail;
    private RegistrationPhase phase = RegistrationPhase.TRANSPORT;

    private IpcChannelPipeline(Consumer<Throwable> close) {
        closeChannel = close;
        head = new IpcChannelHandlerContext(this, transportAdmission);
        tail = head;
    }

    boolean isInactive() {
        return !lifecycle.isActive();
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
        IpcChannelPipeline pipeline =
                new IpcChannelPipeline(Objects.requireNonNull(close, "close"));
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

    /** Reject buffered input and replies from in-flight handlers before notifying the owner. */
    public void stopAdmission() {
        lifecycle.stopAdmission();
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
        lifecycle.closeWhenIdle(
                () -> {
                    try {
                        head.fireChannelInactive(cause);
                    } finally {
                        closeStreams.run();
                    }
                });
    }

    /** Every successful entry has one matching leave, including type mismatches and failures. */
    @FunctionalInterface
    interface CallbackAdmission {
        boolean tryEnter();

        default void leave() {}
    }

    /**
     * One monitor orders endpoint admission, stop and the last callback's return. The transport
     * only observes the stop flag. No user code or stream operation runs under this monitor.
     */
    private static final class CallbackLifecycle implements CallbackAdmission {
        private volatile boolean inactive;
        private int inFlight;
        private Runnable deferredClose;

        boolean isActive() {
            return !inactive;
        }

        @Override
        public synchronized boolean tryEnter() {
            if (inactive) {
                return false;
            }
            inFlight++;
            return true;
        }

        synchronized void stopAdmission() {
            inactive = true;
        }

        @Override
        public void leave() {
            Runnable finish;
            synchronized (this) {
                if (--inFlight != 0 || deferredClose == null) {
                    return;
                }
                finish = deferredClose;
                deferredClose = null;
            }
            finish.run();
        }

        // The owner can unblock the very last callback during notification. In that case this
        // thread runs the teardown. Otherwise the last callback claims it, even on self-close.
        void closeWhenIdle(Runnable finish) {
            synchronized (this) {
                inactive = true;
                if (inFlight != 0) {
                    if (deferredClose == null) {
                        deferredClose = finish;
                    }
                    return;
                }
            }
            finish.run();
        }
    }
}
