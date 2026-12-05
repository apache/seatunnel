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

package org.apache.seatunnel.engine.cluster.rpc;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Optional;
import java.util.Set;

/** The single table both transports use to find the handler of an engine RPC method. */
@Experimental
public interface RpcRegistry {

    /**
     * Registers the handler of a method.
     *
     * @param method method identity
     * @param handler handler body
     * @throws IllegalStateException when the method already has a handler
     */
    void register(RpcMethod method, RpcHandler handler);

    /**
     * Looks up the handler of a method.
     *
     * @param method method identity
     * @return the handler, or empty when the method is not registered
     */
    Optional<RpcHandler> handler(RpcMethod method);

    /** @return a snapshot of the registered methods */
    Set<RpcMethod> methods();

    /**
     * Removes a method.
     *
     * @param method method identity
     * @return true when a handler was removed
     */
    boolean unregister(RpcMethod method);
}
