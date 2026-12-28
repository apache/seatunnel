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

/**
 * Transport-neutral body of one engine RPC method.
 *
 * <p>The handler receives the encoded request and returns the encoded response. It must not depend
 * on Hazelcast operations, NodeEngine or a gRPC context; the business logic lives here so both
 * transports can share it.
 */
@Experimental
@FunctionalInterface
public interface RpcHandler {

    /**
     * Handles one request.
     *
     * @param request encoded request, possibly empty but never null
     * @return encoded response, possibly empty but never null
     * @throws Exception when the call fails
     */
    byte[] handle(byte[] request) throws Exception;
}
