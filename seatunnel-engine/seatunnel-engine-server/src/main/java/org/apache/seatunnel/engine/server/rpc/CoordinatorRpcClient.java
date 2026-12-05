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
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;

/**
 * Sends one engine RPC frame to the coordinator.
 *
 * <p>It is the narrow seam a worker needs: an encoder from this package, a transport that knows
 * where the coordinator is, and nothing else. The gRPC client and the in-memory dispatcher both
 * satisfy it, so the reporting code is transport-independent and the same tests cover both.
 */
@Experimental
@FunctionalInterface
public interface CoordinatorRpcClient {

    /**
     * Invokes one method on the coordinator.
     *
     * @param method method identity
     * @param payload encoded request
     * @return encoded response
     * @throws Exception when the call fails
     */
    byte[] invoke(RpcMethod method, byte[] payload) throws Exception;
}
