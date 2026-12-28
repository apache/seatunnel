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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;

/**
 * Outcome of one engine call, carried inside the reply frame.
 *
 * <p>The status is application level: it survives even when the transport itself completes, so the
 * caller can follow a coordinator redirect or retry a rejected request without inspecting gRPC
 * status codes. The numeric ids are part of the wire contract and never change.
 */
@Experimental
public enum RpcStatus {

    /** The handler ran and the payload is its response. */
    OK(0),
    /** The request frame is malformed or belongs to another cluster. */
    INVALID_REQUEST(1),
    /** The receiver has no handler for the method. */
    UNKNOWN_METHOD(2),
    /** The request came from an older coordinator generation and was fenced. */
    STALE_GENERATION(3),
    /** The receiver is not the current coordinator; its reply names the coordinator address. */
    NOT_COORDINATOR(4),
    /** The receiver cannot serve right now; retrying may succeed. */
    RETRYABLE(5),
    /** The handler failed. */
    INTERNAL(6),
    /** The peer speaks an incompatible protocol or feature level. */
    UNSUPPORTED_VERSION(7);

    private final int id;

    RpcStatus(int id) {
        this.id = id;
    }

    /** @return stable wire id */
    public int id() {
        return id;
    }

    /**
     * Resolves a wire id.
     *
     * @param id stable wire id
     * @return the status
     * @throws ClusterException when the id belongs to a newer protocol
     */
    public static RpcStatus fromId(int id) {
        for (RpcStatus status : values()) {
            if (status.id == id) {
                return status;
            }
        }
        throw new ClusterException("Unknown engine RPC status id: " + id);
    }
}
