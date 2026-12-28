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

import com.hazelcast.cluster.Address;

/**
 * An operation whose body is an engine RPC frame.
 *
 * <p>Operations used to carry their logic themselves, which tied every sender to the Hazelcast
 * operation service. The ones that have already been reduced to a thin envelope expose the frame
 * here instead, so the data plane can send the very same request over whichever transport the
 * control plane provides. The Hazelcast path still serializes the operation as before, which keeps
 * the wire unchanged for existing clusters.
 */
@Experimental
public interface RpcOperation {

    /**
     * Returns the method this operation invokes.
     *
     * @return method identity
     */
    RpcMethod rpcMethod();

    /**
     * Encodes the request frame.
     *
     * @return frame bytes
     */
    byte[] encodeRequest();

    /**
     * Decodes the response frame.
     *
     * @param payload frame bytes returned by {@link #rpcMethod()}
     * @return the operation's response, or {@code null} when the method returns nothing
     */
    Object decodeResponse(byte[] payload);

    /**
     * Supplies the address of this node before the request is encoded.
     *
     * <p>Some frames name the sender so the receiver can route replies back to it. The Hazelcast
     * operation service fills that in from the operation context; a transport that hands the
     * operation to another sender has to set it here. Operations whose frame carries no sender
     * ignore it.
     *
     * @param callerAddress address of the node sending the operation
     */
    default void setCallerAddress(Address callerAddress) {}
}
