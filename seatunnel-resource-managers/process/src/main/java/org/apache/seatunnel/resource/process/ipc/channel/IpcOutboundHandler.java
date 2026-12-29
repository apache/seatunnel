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
 * Accepts an outbound value before the next encoding or transport step. Writes travel towards the
 * head of the channel.
 *
 * @param <OutboundT> type accepted by this stage, such as an RPC envelope or encoded frame
 */
public interface IpcOutboundHandler<OutboundT> extends IpcChannelHandler {
    /** Runtime message type used by the pipeline to skip incompatible handlers. */
    Class<OutboundT> outboundType();

    /**
     * Transforms or consumes one outbound message. Forwarding with {@link
     * IpcChannelHandlerContext#write} resumes at the previous outbound handler.
     *
     * @param ctx current position in the pipeline
     * @param message request, reply or encoded frame at this stage
     * @throws Exception if the message cannot be admitted, encoded or enqueued
     */
    void write(IpcChannelHandlerContext ctx, OutboundT message) throws Exception;
}
