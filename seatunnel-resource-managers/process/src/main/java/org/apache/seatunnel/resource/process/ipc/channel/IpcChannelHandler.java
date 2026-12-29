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

/**
 * One step in a connection's ordered pipeline. Each endpoint installs its own handlers before
 * opening the reader.
 *
 * <p>Lifecycle events move from transport to application. Handlers that own resources release them
 * on disconnect and forward the event so pending calls and dispatch threads can also be stopped.
 * Inbound calls may run concurrently after dispatch.
 */
public interface IpcChannelHandler {
    /**
     * Propagates activation after registration is complete and before the first frame is read.
     *
     * @param ctx this handler's position in the pipeline
     */
    default void channelActive(IpcChannelHandlerContext ctx) {
        ctx.fireChannelActive();
    }

    /**
     * Releases per-channel resources after EOF, transport failure or explicit close.
     *
     * @param ctx this handler's position in the pipeline
     * @param cause original failure or the reason for a normal close
     */
    default void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
        ctx.fireChannelInactive(cause);
    }
}
