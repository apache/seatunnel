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

package org.apache.seatunnel.resource.process.ipc.protocol;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;

/**
 * One locally issued RPC. The frame carries the request ID, command code and encoded payload. The
 * reply promise stays on the sending side.
 *
 * @param <RequestT> payload defined by the selected command
 * @param <ResponseT> result delivered to the caller
 */
public final class IpcRequest<RequestT, ResponseT> implements IpcEnvelope {
    public final long id;
    public final IpcMessage type;
    public final RequestT payload;
    private final IpcCommand<RequestT, ResponseT> command;
    private final IpcPromise<ResponseT> completion;
    private TrafficClass trafficClass;

    public IpcRequest(long id, IpcCommand<RequestT, ResponseT> command, RequestT payload) {
        if (id <= 0) {
            throw new IllegalArgumentException("Invalid IPC request ID " + id);
        }
        this.id = id;
        this.command = command;
        this.completion = command.newPromise();
        this.type = command.type();
        this.payload = payload;
        this.trafficClass = type.lane.trafficClass;
    }

    /** Encodes the request using the same command registered at the receiving endpoint. */
    @Override
    public void writeTo(ObjectDataOutput output) throws IOException {
        command.encode(payload, output);
    }

    /** Internal wire completion retained by the correlation table without retaining the payload. */
    public IpcPromise<ResponseT> completion() {
        return completion;
    }

    /** Returns a checked view whose cancellation cannot release the underlying reservation. */
    public CompletableFuture<ResponseT> response() {
        return completion.view();
    }

    public TrafficClass trafficClass() {
        return trafficClass;
    }

    /**
     * Charges a large nested split transfer against checkpoint bytes without changing its dispatch
     * lane. Must run before the pending-request handler admits the call.
     */
    public void useCheckpointBudget() {
        trafficClass = TrafficClass.CHECKPOINT;
    }
}
