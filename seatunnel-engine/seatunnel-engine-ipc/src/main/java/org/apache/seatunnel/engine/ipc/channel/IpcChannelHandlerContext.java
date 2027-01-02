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

import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline.CallbackAdmission;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One link per handler, shared by all messages on the channel. Continuations always start at the
 * adjacent handler so nested reads and replies never restart the current handler.
 */
public final class IpcChannelHandlerContext {
    private final IpcChannelHandler handler;
    private final IpcChannelPipeline pipeline;
    private final CallbackAdmission admission;
    private final IpcChannelHandlerContext previous;
    private IpcChannelHandlerContext next;
    private final AtomicBoolean notified = new AtomicBoolean();

    /** Head sentinel. Only real handlers participate in event delivery. */
    IpcChannelHandlerContext(IpcChannelPipeline pipeline, CallbackAdmission admission) {
        this.handler = null;
        this.admission = admission;
        this.pipeline = pipeline;
        this.previous = null;
    }

    private IpcChannelHandlerContext(
            IpcChannelHandler handler,
            IpcChannelHandlerContext previous,
            CallbackAdmission admission) {
        this.admission = admission;
        this.handler = handler;
        this.pipeline = previous.pipeline;
        this.previous = previous;
    }

    IpcChannelHandlerContext append(IpcChannelHandler handler, CallbackAdmission admission) {
        next = new IpcChannelHandlerContext(handler, this, admission);
        return next;
    }

    /** @return whether the channel has stopped admitting new callbacks */
    public boolean isInactive() {
        return pipeline.isInactive();
    }

    /**
     * Continues at the next inbound handler, skipping outbound-only steps. Once admission stops,
     * discard buffered input even if a previously entered handler is still running.
     *
     * @param message current or transformed message
     * @param <T> incoming message type
     * @throws IOException if the message reaches the tail without a handler
     * @throws Exception if a downstream handler rejects the message
     */
    public <T> void fireChannelRead(T message) throws Exception {
        if (isInactive()) {
            return;
        }
        for (IpcChannelHandlerContext link = next; link != null; link = link.next) {
            if (link.handler instanceof IpcInboundHandler<?>
                    && link.read((IpcInboundHandler<?>) link.handler, message)) {
                return;
            }
        }
        throw new IOException("Unhandled IPC message of type " + message.getClass().getName());
    }

    /**
     * Writes towards the transport starting before this handler. A response issued by an inbound
     * handler bypasses that same handler on the return path.
     *
     * @param message outbound value or encoded frame
     * @param <T> outgoing message type
     * @throws Exception if the message cannot be written
     */
    public <T> void write(T message) throws Exception {
        if (previous == null) {
            throw new IOException("No previous IPC handler");
        }
        previous.writeFromHere(message);
    }

    <T> void writeFromHere(T message) throws Exception {
        if (isInactive()) {
            throw new IOException("IPC channel is not active");
        }
        for (IpcChannelHandlerContext link = this; link != null; link = link.previous) {
            if (link.handler instanceof IpcOutboundHandler<?>
                    && link.write((IpcOutboundHandler<?>) link.handler, message)) {
                return;
            }
        }
        throw new IOException("No IPC transport for outbound message");
    }

    /**
     * Keep the handler admitted through matching and delivery. A matcher can close the channel, so
     * check for shutdown again before calling the handler.
     *
     * @return false only if the next handler should try the message
     */
    private <IN> boolean read(IpcInboundHandler<IN> receiver, Object message) throws Exception {
        if (!admission.tryEnter()) {
            return true;
        }
        try {
            Class<IN> type = receiver.inboundType();
            if (isInactive()) {
                return true;
            }
            if (!type.isInstance(message)) {
                return false;
            }
            receiver.channelRead(this, type.cast(message));
            return true;
        } finally {
            admission.leave();
        }
    }

    /**
     * Reject a write if the channel closes during matching, even when the message matched.
     *
     * @return false only if the previous handler should try the message
     */
    private <OUT> boolean write(IpcOutboundHandler<OUT> sender, Object message) throws Exception {
        if (!admission.tryEnter()) {
            throw new IOException("IPC channel is not active");
        }
        try {
            OUT matched = sender.matchOutbound(message);
            if (isInactive()) {
                throw new IOException("IPC channel is not active");
            }
            if (matched == null) {
                return false;
            }
            sender.write(this, matched);
            return true;
        } finally {
            admission.leave();
        }
    }

    /** Forwards activation to the next handler before the transport starts reading. */
    public void fireChannelActive() {
        if (next != null && next.admission.tryEnter()) {
            try {
                next.handler.channelActive(next);
            } finally {
                next.admission.leave();
            }
        }
    }

    /**
     * Forwards the original disconnect cause to the remaining handlers.
     *
     * @param cause first terminal event observed by this connection
     */
    public void fireChannelInactive(Throwable cause) {
        if (next == null || !next.notified.compareAndSet(false, true)) {
            return;
        }
        try {
            next.handler.channelInactive(next, cause);
        } catch (RuntimeException failure) {
            if (failure != cause) {
                cause.addSuppressed(failure);
            }
        } finally {
            // A handler may omit forwarding, fail before forwarding, or forward and then fail.
            // Each context claims delivery before entering user code, including on re-entry.
            next.fireChannelInactive(cause);
        }
    }

    /**
     * Invalidates the entire connection after an unrecoverable transport or protocol error.
     *
     * @param cause failure to propagate to outstanding requests
     */
    public void close(Throwable cause) {
        pipeline.close(cause);
    }
}
