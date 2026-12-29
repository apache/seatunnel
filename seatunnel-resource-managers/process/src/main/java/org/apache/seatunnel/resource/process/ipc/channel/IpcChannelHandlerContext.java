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

package org.apache.seatunnel.resource.process.ipc.channel;

import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;

import java.io.IOException;
import java.util.function.Consumer;

/**
 * One link per handler, shared by all requests on the channel. Continuations always start at the
 * adjacent handler so nested reads and replies never restart the current handler.
 */
public final class IpcChannelHandlerContext {
    private final IpcChannelHandler handler;
    private final Consumer<Throwable> closeChannel;
    private final IpcChannelHandlerContext previous;
    private IpcChannelHandlerContext next;

    /** Head sentinel. Only real handlers participate in event delivery. */
    IpcChannelHandlerContext(Consumer<Throwable> closeChannel) {
        this.handler = null;
        this.closeChannel = closeChannel;
        this.previous = null;
    }

    private IpcChannelHandlerContext(IpcChannelHandler handler, IpcChannelHandlerContext previous) {
        this.handler = handler;
        this.closeChannel = previous.closeChannel;
        this.previous = previous;
    }

    IpcChannelHandlerContext append(IpcChannelHandler handler) {
        next = new IpcChannelHandlerContext(handler, this);
        return next;
    }

    /**
     * Continues at the next inbound handler, skipping outbound-only steps.
     *
     * @param message current or transformed message
     * @param <MessageT> incoming message type
     * @return result of the first handler that consumes the message
     * @throws IOException if the request reaches the tail without a handler
     * @throws Exception if a downstream handler rejects the message
     */
    public <MessageT> IpcReply<?> fireChannelRead(MessageT message) throws Exception {
        for (IpcChannelHandlerContext link = next; link != null; link = link.next) {
            if (link.handler instanceof IpcInboundHandler<?>) {
                IpcInboundHandler<?> receiver = (IpcInboundHandler<?>) link.handler;
                if (receiver.inboundType().isInstance(message)) {
                    return link.read(receiver, message);
                }
            }
        }
        throw new IOException("Unhandled process IPC message " + message);
    }

    /**
     * Writes towards the transport starting before this handler. Replies issued by the dispatcher
     * therefore bypass task admission and cannot recursively invoke the request handler.
     *
     * @param message outbound request, reply or encoded frame
     * @param <MessageT> outgoing message type
     * @throws Exception if the message cannot be written
     */
    public <MessageT> void write(MessageT message) throws Exception {
        if (previous == null) {
            throw new IOException("No previous IPC handler");
        }
        previous.writeFromHere(message);
    }

    <MessageT> void writeFromHere(MessageT message) throws Exception {
        for (IpcChannelHandlerContext link = this; link != null; link = link.previous) {
            if (link.handler instanceof IpcOutboundHandler<?>) {
                IpcOutboundHandler<?> sender = (IpcOutboundHandler<?>) link.handler;
                if (sender.outboundType().isInstance(message)) {
                    link.write(sender, message);
                    return;
                }
            }
        }
        throw new IOException("No IPC transport for outbound message");
    }

    private <InboundT, MessageT> IpcReply<?> read(
            IpcInboundHandler<InboundT> receiver, MessageT message) throws Exception {
        return receiver.channelRead(this, receiver.inboundType().cast(message));
    }

    private <OutboundT, MessageT> void write(IpcOutboundHandler<OutboundT> sender, MessageT message)
            throws Exception {
        sender.write(this, sender.outboundType().cast(message));
    }

    /** Forwards activation to the next handler before the transport starts reading. */
    public void fireChannelActive() {
        if (next != null) {
            next.handler.channelActive(next);
        }
    }

    /** Forwards the original disconnect cause to the remaining handlers. */
    public void fireChannelInactive(Throwable cause) {
        if (next != null) {
            next.handler.channelInactive(next, cause);
        }
    }

    /**
     * Invalidates the entire connection after an unrecoverable transport or protocol error.
     *
     * @param cause failure to propagate to outstanding requests
     */
    public void close(Throwable cause) {
        closeChannel.accept(cause);
    }
}
