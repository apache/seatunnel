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
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.exception.RpcInvocationException;
import org.apache.seatunnel.engine.cluster.exception.UnknownRpcMethodException;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-process dispatcher for the engine RPC registry.
 *
 * <p>It is used by local mode, deterministic simulation and tests. A transport adapter looks the
 * handler up in this registry and calls {@link #invoke}; the handler never sees the transport.
 */
@Experimental
public final class InMemoryRpcDispatcher implements RpcRegistry {

    private final Map<RpcMethod, RpcHandler> handlers = new ConcurrentHashMap<>();

    @Override
    public void register(RpcMethod method, RpcHandler handler) {
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(handler, "handler");
        RpcHandler previous = handlers.putIfAbsent(method, handler);
        if (previous != null) {
            throw new IllegalStateException("RPC method is already registered: " + method);
        }
    }

    @Override
    public Optional<RpcHandler> handler(RpcMethod method) {
        if (method == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(handlers.get(method));
    }

    @Override
    public Set<RpcMethod> methods() {
        return Collections.unmodifiableSet(new HashSet<>(handlers.keySet()));
    }

    @Override
    public boolean unregister(RpcMethod method) {
        return method != null && handlers.remove(method) != null;
    }

    /**
     * Dispatches one request to its handler.
     *
     * @param method method identity
     * @param request encoded request, nullable only when the handler accepts null
     * @return the handler's response
     * @throws UnknownRpcMethodException when nobody registered the method
     * @throws RpcInvocationException when the handler failed
     */
    public byte[] invoke(RpcMethod method, byte[] request) {
        RpcHandler handler =
                handler(method)
                        .orElseThrow(() -> new UnknownRpcMethodException(String.valueOf(method)));
        try {
            return handler.handle(request);
        } catch (ClusterException e) {
            throw e;
        } catch (Exception e) {
            throw new RpcInvocationException(method.qualifiedName(), e);
        }
    }
}
