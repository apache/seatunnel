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

import org.apache.seatunnel.resource.process.ipc.protocol.IpcCommand;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;

import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Ordered, bidirectional chain of handlers for one connection.
 *
 * <p>Reads start at the transport and advance towards the endpoint. Writes start at the tail and
 * travel in reverse order. A handler can consume an event or use its context to continue from the
 * adjacent handler. The chain is immutable once published to the reader and dispatch threads.
 */
public final class IpcChannelPipeline {
    private final Set<IpcMessage> registered = EnumSet.noneOf(IpcMessage.class);
    private final IpcChannelHandlerContext head;
    private IpcChannelHandlerContext tail;
    private boolean initialized;

    private IpcChannelPipeline(Consumer<Throwable> close) {
        head = new IpcChannelHandlerContext(close);
        tail = head;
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
        IpcChannelPipeline pipeline = new IpcChannelPipeline(close);
        initializer.initChannel(pipeline);
        pipeline.initialized = true;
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
        checkInitializing();
        tail = tail.append(Objects.requireNonNull(handler));
        return this;
    }

    /** Appends an inbound step such as a job ownership check before typed message handlers. */
    public IpcChannelPipeline addLast(IpcFrameHandler handler) {
        return addLast((IpcChannelHandler) handler);
    }

    /**
     * Binds one request type to the handler that consumes its payload. Unmatched frames proceed
     * untouched so only one handler deserializes the arguments.
     *
     * @param command shared payload and result contract
     * @param <RequestT> request payload type
     * @param <ResponseT> successful response type
     * @param handler terminal handler for this code
     * @return this pipeline for ordered registration
     * @throws IllegalStateException if registration has finished or this code already has a handler
     */
    public <RequestT, ResponseT> IpcChannelPipeline addLast(
            IpcCommand<RequestT, ResponseT> command,
            IpcMessageHandler<RequestT, ResponseT> handler) {
        checkInitializing();
        Objects.requireNonNull(handler);
        IpcMessage type = command.type();
        if (!registered.add(type)) {
            throw new IllegalStateException("Duplicate IPC handler for " + type);
        }
        return addLast(
                (ctx, frame) -> {
                    if (frame.type == type) {
                        ResponseT response = handler.handle(command.decode(frame.data));
                        return new IpcReply<>(frame.id, IpcMessage.RESPONSE, response);
                    }
                    return ctx.fireChannelRead(frame);
                });
    }

    private void checkInitializing() {
        if (initialized) {
            throw new IllegalStateException("IPC pipeline is already initialized");
        }
    }

    /**
     * Starts an inbound event at the head. A handler forwarding an existing event uses its context
     * instead.
     */
    public <MessageT> IpcReply<?> fireChannelRead(MessageT message) throws Exception {
        return head.fireChannelRead(message);
    }

    /**
     * Starts a locally initiated write at the tail. A reply resumes from the dispatcher context.
     */
    public <MessageT> void write(MessageT message) throws Exception {
        tail.writeFromHere(message);
    }

    /** Activates the installed handlers before enabling reads. */
    public void fireChannelActive() {
        head.fireChannelActive();
    }

    /** Propagates the first close cause so each handler can release its connection-local state. */
    public void fireChannelInactive(Throwable cause) {
        head.fireChannelInactive(cause);
    }
}
