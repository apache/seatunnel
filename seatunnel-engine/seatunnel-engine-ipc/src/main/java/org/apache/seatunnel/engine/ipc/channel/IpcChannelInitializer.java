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

/** Installs the handlers for one endpoint before any bytes are read. */
@FunctionalInterface
public interface IpcChannelInitializer {
    /**
     * Registers the handlers for one endpoint in read order.
     *
     * <p>The initializer runs once during startup. If registration fails or the channel closes
     * before the pipeline is published, the channel skips {@code channelInactive} even for handlers
     * already registered. The caller must arrange cleanup for resources acquired during
     * registration independently of handler callbacks.
     *
     * <p>Prefer acquiring per-connection resources in {@link IpcChannelHandler#channelActive} and
     * releasing them in {@link IpcChannelHandler#channelInactive}. Keep state on each handler
     * instance because subsequent calls may run concurrently.
     *
     * @param pipeline mutable chain that is frozen when initialization returns
     */
    void initChannel(IpcChannelPipeline pipeline);
}
