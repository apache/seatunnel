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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.annotation.Experimental;

import com.hazelcast.cluster.Address;

/**
 * Carries coordinator-to-worker operations of the control plane.
 *
 * <p>The coordinator addresses a worker by {@link Address}. On the Hazelcast plane that is a real
 * cluster member; on the quorum plane it is the worker's engine RPC endpoint, whose port is the
 * worker's {@code cluster.worker.rpc-port}. Which one it is belongs to the transport, not to the
 * caller: the resource manager keeps using the address it already stores in slot profiles.
 *
 * <p>Operations that have been reduced to an {@link RpcOperation} can travel over either transport.
 * The Hazelcast path keeps serializing the operation as before, so the wire format of existing
 * clusters does not change.
 */
@Experimental
public interface WorkerRpcTransport {

    /**
     * Sends one operation to a worker.
     *
     * <p>The returned future completes with the decoded response and fails with the transport
     * failure, so callers keep the asynchronous contract they had with the Hazelcast invocation.
     *
     * @param worker worker address
     * @param operation operation to send
     * @return future of the decoded response
     */
    java.util.concurrent.CompletableFuture<Object> callWorker(
            Address worker, RpcOperation operation);
}
