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
 * Controls whether a handler can begin activation, a read or a write during channel shutdown. The
 * pipeline binds one admission policy to each {@link IpcChannelHandlerContext} at registration.
 *
 * <p>Endpoint handlers use {@link CallbackLifecycle} to keep their resources alive until the last
 * callback returns. The default transport gate only checks whether the channel is active. A decoder
 * blocked on input may need the stream to close before it can return.
 */
@FunctionalInterface
public interface CallbackAdmission {
    /**
     * @return true if dispatch may start, false only when stopping the channel. A successful entry
     *     requires one {@link #leave()} in a finally block, even on a type mismatch or callback
     *     failure.
     */
    boolean tryEnter();

    /**
     * Completes a successful entry. The default does nothing because transport and codec handlers
     * hold no endpoint resources. The last endpoint callback may complete deferred shutdown.
     */
    default void leave() {}
}
