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
 * Carries coordinator-directed operations of the data plane.
 *
 * <p>A task reaches the coordinator for checkpoint acknowledgements, state reports and schema
 * change triggers. Those operations are {@link RpcOperation}s, so the execution context hands the
 * frame to this transport instead of the Hazelcast operation service. When no transport is
 * configured the context keeps using Hazelcast, which is why existing deployments are unaffected.
 */
@Experimental
public interface TaskRpcTransport {

    /**
     * Sends one operation to the coordinator.
     *
     * <p>The returned future completes with the decoded response and fails with the transport
     * failure, so callers keep the asynchronous contract they had with the Hazelcast invocation.
     *
     * @param operation operation to send
     * @return future of the decoded response
     */
    java.util.concurrent.CompletableFuture<Object> callCoordinator(RpcOperation operation);

    /**
     * Sends one operation to another node of the data plane.
     *
     * <p>Source readers and sink writers talk to the task group that coordinates them, which can
     * run on another worker. On the Hazelcast plane that route is the member operation service; a
     * transport without member routing rejects the call instead of silently dropping it.
     *
     * @param member target node
     * @param operation operation to send
     * @return future of the decoded response
     * @throws UnsupportedOperationException when this transport cannot reach a member directly
     */
    java.util.concurrent.CompletableFuture<Object> callMember(
            Address member, RpcOperation operation);
}
