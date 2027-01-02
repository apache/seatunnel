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

/**
 * One step in a connection's ordered pipeline. Each endpoint installs its own handlers before
 * opening the reader.
 *
 * <p>The channel's reader thread invokes inbound handlers synchronously. Outbound handlers run on
 * the submitting threads, so writes can overlap reads and other writes.
 *
 * <p>The channel stops admission and notifies the owner before firing {@code channelInactive}. A
 * close from any thread, including a handler, never waits for callbacks to exit. Admitted endpoint
 * callbacks may finish using their resources. Once they have all returned, each handler in the
 * published pipeline receives the terminal event once, even if an earlier handler fails or omits
 * forwarding. The transport explicitly closes the streams afterward. An interruptible NIO channel
 * may already have closed when the transport interrupted its threads after owner notification. Work
 * handed to another executor has its own lifetime and must arrange its own resource ownership.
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
     * Releases per-channel resources after activation failure, EOF, transport failure or close.
     *
     * <p>Activation may have failed before reaching this handler. Release only resources that
     * {@link #channelActive} actually acquired.
     *
     * @param ctx this handler's position in the pipeline
     * @param cause original failure or the reason for a normal close
     */
    default void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
        ctx.fireChannelInactive(cause);
    }
}
