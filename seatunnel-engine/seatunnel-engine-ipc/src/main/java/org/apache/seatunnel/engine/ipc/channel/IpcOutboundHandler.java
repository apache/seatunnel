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
 * Accepts an outbound value before the next encoding or transport step. Writes travel towards the
 * head of the channel.
 *
 * @param <OUT> type accepted by this stage, such as an application value or encoded frame
 */
public interface IpcOutboundHandler<OUT> extends IpcChannelHandler {
    /**
     * Checks a message against a handler's runtime type without consuming it. Generic frame
     * handlers check the frame class here and validate the ordering key separately.
     *
     * @param type runtime type accepted by the handler
     * @param message candidate from the pipeline
     * @param <T> accepted message type
     * @return the original message if it matches, or {@code null} to skip the handler
     */
    static <T> T match(Class<T> type, Object message) {
        if (!type.isInstance(message)) {
            return null;
        }
        return type.cast(message);
    }

    /**
     * Selects messages for {@link #write}. Matching the value allows a handler to accept generic
     * frames such as {@code OutboundFrame<?>} without manufacturing a parameterized class token. A
     * channel can close during matching, so leave consumption and transformation to the handler
     * callback.
     *
     * @param message candidate from the pipeline
     * @return the original message if accepted, or {@code null} to try the previous handler
     * @see #match
     */
    OUT matchOutbound(Object message);

    /**
     * Transforms or consumes one outbound message. Forwarding with {@link
     * IpcChannelHandlerContext#write} resumes at the previous outbound handler.
     *
     * @param ctx current position in the pipeline
     * @param message value accepted by this handler
     * @throws Exception if the message cannot be admitted, encoded or enqueued
     */
    void write(IpcChannelHandlerContext ctx, OUT message) throws Exception;
}
