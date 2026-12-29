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

/**
 * Consumes a matching inbound event or forwards it through the current context. The pipeline skips
 * this step when the runtime message type does not match.
 *
 * @param <InboundT> type accepted by this stage, such as a decoded frame
 */
public interface IpcInboundHandler<InboundT> extends IpcChannelHandler {
    /** Runtime message type used by the pipeline to skip incompatible handlers. */
    Class<InboundT> inboundType();

    /**
     * Handles the current message or calls {@link IpcChannelHandlerContext#fireChannelRead} to pass
     * it to the next inbound handler.
     *
     * @param ctx current position in the pipeline
     * @param message input stream at the decoder or a decoded frame downstream
     * @return a reply, or {@code null} when this step completed or scheduled the call
     * @throws Exception if decoding or handling fails
     */
    IpcReply<?> channelRead(IpcChannelHandlerContext ctx, InboundT message) throws Exception;
}
